"""Réconcilie les données Silver batch et streaming par identifiant."""
import json
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

ROOT = Path("/opt/project")
LAKE = ROOT / "data/lakehouse"


def main():
    spark = (SparkSession.builder.appName("Olist-Reconciliation")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        batch = spark.read.format("delta").load(str(LAKE / "silver/ecommerce_orders"))
        stream = spark.read.format("delta").load(str(LAKE / "silver/ecommerce_orders_kafka"))
        fields = ["customer_id", "order_purchase_timestamp", "is_cancelled", "item_count",
                  "items_amount", "freight_amount", "payment_amount", "payment_count"]
        joined = stream.alias("s").join(batch.alias("b"), "order_id", "left")
        mismatch = F.col("b.order_id").isNull()
        for name in fields:
            different = ~F.col("s." + name).eqNullSafe(F.col("b." + name))
            # Le flux de production peut ne pas encore avoir de cible connue.
            if name == "is_cancelled":
                different = F.col("s.is_cancelled").isNotNull() & different
            mismatch = mismatch | different
        total = joined.count()
        different = joined.filter(mismatch).count()
        report = {"stream_rows": total, "mismatches": different,
                  "stream_duplicate_ids": stream.count() - stream.select("order_id").distinct().count()}
        folder = ROOT / "data/quality_reports"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / ("reconciliation_" + uuid4().hex + ".json")
        path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Réconciliation : {report} | {path}")
        if not total or different or report["stream_duplicate_ids"]:
            raise ValueError("Réconciliation échouée")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
