"""Valide Bronze, applique les nettoyages documentés et écrit Silver sans perte silencieuse."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, when, current_timestamp

ROOT=Path("/opt/project"); BRONZE=ROOT/"data/lakehouse/bronze/ecommerce_orders"; SILVER=ROOT/"data/lakehouse/silver/ecommerce_orders"

def main():
    spark=(SparkSession.builder.appName("Olist-Bronze-to-Silver")
      .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
    try:
        df=spark.read.format("delta").load(str(BRONZE)); before=df.count()
        print(f"Lignes Bronze avant traitement: {before}")
        dup=df.groupBy("order_id").count().filter(col("count")>1).count()
        print(f"order_id dupliqués (clés): {dup}")
        print("Valeurs nulles avant traitement:")
        df.selectExpr(*[f"sum(case when `{c}` is null then 1 else 0 end) as `{c}`" for c in df.columns]).show(truncate=False)
        # Types; échec explicite plutôt qu'une élimination implicite si conversion invalide.
        typed=(df.withColumn("order_id",trim(col("order_id").cast("string")))
          .withColumn("customer_id",trim(col("customer_id").cast("string")))
          .withColumn("order_purchase_timestamp",col("order_purchase_timestamp").cast("timestamp"))
          .withColumn("is_cancelled",col("is_cancelled").cast("int")))
        for c in ("item_count","payment_count"): typed=typed.withColumn(c,col(c).cast("int"))
        for c in ("items_amount","freight_amount","payment_amount"): typed=typed.withColumn(c,col(c).cast("double"))
        # Règle: espaces périphériques retirés; catégories en minuscules.
        for c in ("customer_city","customer_state"):
            if c in typed.columns: typed=typed.withColumn(c,lower(trim(col(c).cast("string"))))
        # Aucune ligne retirée pour ID/date/cible invalide : ces cas bloquent le job et sont comptés.
        bad=(col("order_id").isNull() | (col("order_id")=="") | col("order_purchase_timestamp").isNull() |
             col("is_cancelled").isNull() | (~col("is_cancelled").isin(0,1)))
        badn=typed.filter(bad).count()
        negative=typed.filter((col("items_amount")<0)|(col("freight_amount")<0)|(col("payment_amount")<0)|(col("item_count")<0)|(col("payment_count")<0)).count()
        print(f"Lignes avec identifiant/date/cible invalide: {badn}; lignes montants/comptes négatifs: {negative}")
        if badn or negative: raise ValueError("Anomalies bloquantes détectées; aucune ligne supprimée. Corriger/quarantainer explicitement.")
        # Doublons: ne pas choisir arbitrairement une occurrence; échec avec décompte.
        if dup: raise ValueError(f"{dup} order_id dupliqués; Silver non écrite pour éviter une suppression arbitraire.")
        # Valeurs manquantes numériques non imputées. Les nulls restent visibles et seront validés GX.
        for c in ("customer_id","customer_city","customer_state"):
            if c in typed.columns: typed=typed.withColumn(c,when(trim(col(c))=="",None).otherwise(col(c)))
        cleaned=typed.withColumn("silver_processed_at",current_timestamp())
        # La table existante est conservée; Delta ajoute une nouvelle version transactionnelle.
        cleaned.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(str(SILVER))
        out=spark.read.format("delta").load(str(SILVER)); after=out.count()
        print(f"Lignes Silver après traitement: {after}; lignes écartées: {before-after}")
        print("Répartition is_cancelled:"); out.groupBy("is_cancelled").count().orderBy("is_cancelled").show()
        print("Types Silver:"); out.printSchema()
    finally: spark.stop()
if __name__=="__main__": main()