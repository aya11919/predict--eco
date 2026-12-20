"""Construit un instantané analytique Gold depuis Silver, les sources et le test ML."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path("/opt/project")
RAW = Path(os.environ.get("OLIST_DATA_DIR", ROOT / "data/raw"))
LAKE = ROOT / "data/lakehouse"
OUT = LAKE / "gold/decision_v1"


def main():
    if OUT.exists():
        if (OUT / "_delta_log").is_dir():
            print(f"Gold analytique existante conservée : {OUT}")
            return
        raise FileExistsError(f"Sortie partielle : {OUT}")
    for name in ("olist_order_items_dataset.csv", "olist_products_dataset.csv",
                 "olist_order_payments_dataset.csv"):
        if not (RAW / name).is_file():
            raise FileNotFoundError(RAW / name)
    spark = (SparkSession.builder.appName("Olist-Decision-Gold")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        def csv(name):
            return spark.read.option("header", True).option("inferSchema", True).csv(str(RAW / name))
        silver = spark.read.format("delta").load(str(LAKE / "silver/ecommerce_orders"))
        silver.selectExpr("order_id", "to_date(order_purchase_timestamp) AS purchase_date",
                          "is_cancelled", "payment_amount").createOrReplaceTempView("orders_base")
        csv("olist_order_items_dataset.csv").createOrReplaceTempView("raw_items")
        csv("olist_products_dataset.csv").createOrReplaceTempView("raw_products")
        csv("olist_order_payments_dataset.csv").createOrReplaceTempView("raw_payments")
        # Agréger avant les jointures pour éviter le produit articles × paiements.
        spark.sql("""
          SELECT i.order_id, coalesce(p.product_category_name, 'inconnue') AS category,
                 sum(i.price + i.freight_value) AS amount
          FROM raw_items i LEFT JOIN raw_products p ON i.product_id = p.product_id
          GROUP BY i.order_id, coalesce(p.product_category_name, 'inconnue')
        """).createOrReplaceTempView("item_categories")
        spark.sql("""
          SELECT order_id, coalesce(payment_type, 'inconnu') AS payment_type,
                 sum(payment_value) AS amount
          FROM raw_payments GROUP BY order_id, coalesce(payment_type, 'inconnu')
        """).createOrReplaceTempView("payment_types")
        spark.read.format("delta").load(str(LAKE / "gold/v1_predictions")) \
            .select("order_id", "risk_level").createOrReplaceTempView("test_risks")
        result = spark.sql((Path(__file__).parent / "decision.sql").read_text(encoding="utf-8"))
        result.write.format("delta").mode("errorifexists").save(str(OUT))
        result.groupBy("dimension").count().show()
        print(f"Gold analytique créée : {OUT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
