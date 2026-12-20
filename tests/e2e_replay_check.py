"""Prépare ou vérifie un replay réel de 100 commandes Olist inédites en Silver."""
import argparse
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path("/opt/project")
LAKE = ROOT / "data/lakehouse"
PATHS = {
    "bronze": LAKE / "bronze/ecommerce_orders_kafka",
    "silver": LAKE / "silver/ecommerce_orders_kafka",
    "predictions": LAKE / "gold/stream_predictions_v2",
}


def load_tables(spark):
    return {name: spark.read.format("delta").load(str(path)) for name, path in PATHS.items()}


def prepare(tables, folder):
    if folder.exists():
        raise FileExistsError(f"Le dossier existe déjà : {folder}")
    known = {r.order_id for r in tables["silver"].select("order_id").collect()}
    known.update(r.order_id for r in tables["predictions"].select("order_id").collect())
    selected = []
    with (ROOT / "data/processed/ecommerce_orders.csv").open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        fields = reader.fieldnames
        for row in reader:
            try:
                eligible = int(row["item_count"]) > 0 and int(row["payment_count"]) > 0 and float(row["payment_amount"]) > 0
            except (ValueError, TypeError):
                eligible = False
            if eligible and row["order_id"] not in known:
                selected.append(row)
                known.add(row["order_id"])
            if len(selected) == 100:
                break
    if len(selected) != 100:
        raise ValueError(f"Seulement {len(selected)} commandes inédites admissibles")
    before = {name: df.count() for name, df in tables.items()}
    folder.mkdir(parents=True, exist_ok=False)
    with (folder / "input.csv").open("x", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(selected)
    (folder / "manifest.json").write_text(json.dumps({
        "before": before, "ids": [row["order_id"] for row in selected]
    }, indent=2), encoding="utf-8")
    print(f"Préparation terminée : {folder}; volumes initiaux={before}")


def verify(tables, folder):
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    ids = manifest["ids"]
    results = {}
    for name, df in tables.items():
        total = df.count()
        if name == "bronze":
            scoped = df.filter(F.get_json_object("payload", "$.order_id").isin(ids))
        else:
            scoped = df.filter(F.col("order_id").isin(ids))
        n = scoped.count()
        if name == "bronze":
            unique = scoped.select(F.get_json_object("payload", "$.order_id").alias("id")).distinct().count()
        else:
            unique = scoped.select("order_id").distinct().count()
        results[name] = {"total": total, "delta": total - manifest["before"][name],
                         "replay_rows": n, "replay_unique": unique}
    pred = tables["predictions"].filter(F.col("order_id").isin(ids))
    invalid = pred.filter(F.col("probability_cancel").isNull() | F.isnan("probability_cancel") |
                          ~F.col("probability_cancel").between(0, 1) |
                          F.col("risk_level").isNull() | ~F.col("risk_level").isin("faible", "moyen", "élevé")).count()
    print(json.dumps({"tables": results, "predictions_invalides": invalid}, ensure_ascii=False, indent=2))
    if invalid or any(v["replay_unique"] != 100 or v["replay_rows"] != 100 for v in results.values()):
        raise AssertionError("Replay incomplet, doublonné ou prédictions invalides")
    print("Validation End-to-End : PASS")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["prepare", "verify"])
    parser.add_argument("run_id")
    args = parser.parse_args()
    if not args.run_id.isalnum():
        parser.error("run_id doit être alphanumérique")
    folder = ROOT / "data/e2e_runs" / args.run_id
    spark = (SparkSession.builder.appName("Olist-E2E")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        tables = load_tables(spark)
        (prepare if args.action == "prepare" else verify)(tables, folder)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()