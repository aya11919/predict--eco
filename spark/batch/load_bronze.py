"""Charge le CSV préparé dans la couche Bronze Delta Lake."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

ROOT = Path("/opt/project")
INPUT = ROOT / "data/processed/ecommerce_orders.csv"
OUTPUT = ROOT / "data/lakehouse/bronze/ecommerce_orders"


def main() -> None:
    if not INPUT.is_file():
        raise FileNotFoundError(f"CSV d'entrée introuvable : {INPUT}")

    spark = (
        SparkSession.builder.appName("Olist-Bronze-Batch")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    try:
        source = spark.read.option("header", True).option("inferSchema", True).csv(str(INPUT))
        bronze = source.withColumn("ingestion_timestamp", current_timestamp()).withColumn("source_system", lit("olist_csv"))
        bronze.write.format("delta").mode("overwrite").save(str(OUTPUT))
        check = spark.read.format("delta").load(str(OUTPUT))
        print(f"Bronze Delta écrit : {OUTPUT}")
        print(f"Lignes : {check.count()} | Colonnes : {len(check.columns)}")
        check.printSchema()
        check.select("order_id", "is_cancelled", "ingestion_timestamp", "source_system").show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()