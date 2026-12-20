"""Règles Great Expectations sur une table Silver Spark."""
import argparse
import json
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, types as T

SUITE = Path(__file__).parent / "suites" / "silver.json"
ROOT = Path("/opt/project")


def validate_silver(df, label="silver", report_dir=None, allow_unlabelled=False):
    import great_expectations as gx
    from great_expectations.core import ExpectationConfiguration, ExpectationSuite

    # Contrôle des types Spark avant les règles de valeurs Great Expectations.
    expected = {
        "order_id": T.StringType, "customer_id": T.StringType,
        "order_purchase_timestamp": T.TimestampType, "is_cancelled": T.IntegerType,
        "item_count": T.IntegerType, "payment_count": T.IntegerType,
        "items_amount": T.DoubleType, "freight_amount": T.DoubleType,
        "payment_amount": T.DoubleType, "customer_city": T.StringType,
        "customer_state": T.StringType,
    }
    fields = {f.name: f.dataType for f in df.schema.fields}
    type_errors = {name: str(fields.get(name)) for name, kind in expected.items()
                   if name not in fields or not isinstance(fields[name], kind)}
    # LongType est également accepté pour les compteurs.
    for name in ("item_count", "payment_count"):
        if isinstance(fields.get(name), T.LongType):
            type_errors.pop(name, None)
    config = json.loads(SUITE.read_text(encoding="utf-8"))
    if allow_unlabelled:
        config["expectations"] = [r for r in config["expectations"]
            if not (r["expectation_type"] == "expect_column_values_to_not_be_null"
                    and r["kwargs"].get("column") == "is_cancelled")]
    suite = ExpectationSuite(
        expectation_suite_name=config["name"],
        expectations=[ExpectationConfiguration(**rule) for rule in config["expectations"]],
    )
    context = gx.get_context(mode="ephemeral")
    source = context.sources.add_spark(name="olist_spark")
    asset = source.add_dataframe_asset(name="silver")
    request = asset.build_batch_request(dataframe=df)
    context.add_or_update_expectation_suite(expectation_suite=suite)
    validator = context.get_validator(batch_request=request, expectation_suite_name=config["name"])
    result = validator.validate(result_format={"result_format": "SUMMARY", "partial_unexpected_count": 0})
    rules = [{"rule": r.expectation_config.expectation_type, "success": bool(r.success),
              "column": r.expectation_config.kwargs.get("column")} for r in result.results]
    report = {"label": label, "success": bool(result.success and not type_errors),
              "type_errors": type_errors, "rules": rules}
    destination = Path(report_dir) if report_dir else ROOT / "data" / "quality_reports"
    destination.mkdir(parents=True, exist_ok=True)
    path = destination / f"{label}_{uuid4().hex}.json"
    with path.open("x", encoding="utf-8") as out:
        json.dump(report, out, ensure_ascii=False, indent=2)
    print(f"Great Expectations : {sum(r['success'] for r in rules)}/{len(rules)} règles réussies")
    print(f"Types invalides : {type_errors} | Rapport : {path}")
    if not report["success"]:
        raise ValueError(f"Validation Silver échouée. Voir {path}")
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default="/opt/project/data/lakehouse/silver/ecommerce_orders")
    parser.add_argument("--label", default="silver")
    parser.add_argument("--allow-unlabelled", action="store_true")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("Olist-GX-Silver")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        validate_silver(spark.read.format("delta").load(args.path), args.label, allow_unlabelled=args.allow_unlabelled)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
