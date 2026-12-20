"""Gold v2 : agrégats, variables temporelles et encodage client, split chronologique.
Les sorties v2 sont neuves et ne remplacent aucune table existante.
"""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, dayofweek, hour, dayofmonth, year, unix_timestamp, lit, when, coalesce
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler

ROOT=Path("/opt/project")
SILVER=ROOT/"data/lakehouse/silver/ecommerce_orders"
GOLD=ROOT/"data/lakehouse/gold"
ALL=GOLD/"v2_cancellation_features"
TRAIN=GOLD/"v2_train_chronological"
TEST=GOLD/"v2_test_chronological"


def main():
    if not SILVER.is_dir(): raise FileNotFoundError(f"Silver absente: {SILVER}")
    for path in (ALL,TRAIN,TEST):
        if path.exists(): raise FileExistsError(f"Sortie déjà existante, refus d'écraser: {path}")
    spark=(SparkSession.builder.appName("Olist-Gold-Features-v2")
      .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
    try:
        df=spark.read.format("delta").load(str(SILVER))
        required={"order_id","order_purchase_timestamp","is_cancelled","item_count","payment_count","items_amount","freight_amount","payment_amount","customer_state"}
        missing=required-set(df.columns)
        if missing: raise ValueError("Silver ne contient pas les colonnes nécessaires: "+", ".join(sorted(missing)))
        # Filtrage d'éligibilité, selon le cahier de règles: commande avec article et paiement positif.
        eligible=df.filter((col("item_count")>0)&(col("payment_count")>0)&(col("payment_amount")>0))
        eligible=eligible.filter(~((year("order_purchase_timestamp")==2018)&month("order_purchase_timestamp").isin(9,10)))
        # N'utiliser que les colonnes justifiées. Les identifiants n'entrent pas dans les prédicteurs.
        base=eligible.select(
            "order_id","order_purchase_timestamp","is_cancelled",
            col("item_count").cast("double"),col("items_amount").cast("double"),
            col("freight_amount").cast("double"),col("payment_amount").cast("double"),
            col("payment_count").cast("double"),coalesce(col("customer_state"),lit("unknown")).alias("customer_state"),
            month("order_purchase_timestamp").cast("double").alias("purchase_month"),
            dayofweek("order_purchase_timestamp").cast("double").alias("purchase_day_of_week"),
            dayofmonth("order_purchase_timestamp").cast("double").alias("purchase_day_of_month"),
            hour("order_purchase_timestamp").cast("double").alias("purchase_hour"),
            (unix_timestamp("order_purchase_timestamp")/86400.0).alias("purchase_epoch_days")
        ).withColumn("freight_ratio",when(col("items_amount")>0,col("freight_amount")/col("items_amount")).otherwise(0.0))
        base=base.withColumn("avg_item_price",when(col("item_count")>0,col("items_amount")/col("item_count")).otherwise(0.0))
        # Split chronologique; quantile calculé sur timestamp numérique pour Spark.
        q=base.approxQuantile("purchase_epoch_days",[0.8],0.001)
        if not q: raise ValueError("Impossible de calculer le seuil temporel.")
        split=base.withColumn("split",when(col("purchase_epoch_days")<=lit(q[0]),lit("train")).otherwise(lit("test")))
        train_raw=split.filter(col("split")=="train"); test_raw=split.filter(col("split")=="test")
        if train_raw.count()==0 or test_raw.count()==0: raise ValueError("Split temporel vide.")
        # Ajustement StringIndexer/OneHotEncoder uniquement sur train, puis application au test.
        indexer=StringIndexer(inputCol="customer_state",outputCol="customer_state_index",handleInvalid="keep")
        encoder=OneHotEncoder(inputCols=["customer_state_index"],outputCols=["customer_state_ohe"],handleInvalid="keep")
        numeric=["item_count","items_amount","freight_amount","payment_amount","payment_count","freight_ratio","avg_item_price","purchase_month","purchase_day_of_week","purchase_day_of_month","purchase_hour","purchase_epoch_days"]
        assembler=VectorAssembler(inputCols=numeric+["customer_state_ohe"],outputCol="features",handleInvalid="error")
        pipeline=Pipeline(stages=[indexer,encoder,assembler]); model=pipeline.fit(train_raw)
        transformed=model.transform(split)
        # Les colonnes ID/target/date restent pour la traçabilité; seules features est l'entrée prédictive.
        output=transformed.select("order_id","order_purchase_timestamp","is_cancelled","split",*numeric,"customer_state","customer_state_index","customer_state_ohe","features")
        cutoff=output.filter(col("split")=="train").agg({"order_purchase_timestamp":"max"}).first()[0]
        test_min=output.filter(col("split")=="test").agg({"order_purchase_timestamp":"min"}).first()[0]
        if cutoff>test_min: raise ValueError("Le train contient une date ultérieure au test.")
        # Bornes temporelles pour rapporter toute partition non contiguë ou inattendue.
        for part in ("train","test"):
            output.filter(col("split")==part).agg({"order_purchase_timestamp":"min"}).withColumnRenamed("min(order_purchase_timestamp)","min_date").show(truncate=False)
            output.filter(col("split")==part).agg({"order_purchase_timestamp":"max"}).withColumnRenamed("max(order_purchase_timestamp)","max_date").show(truncate=False)
        print(f"Cutoff (max train): {cutoff}; min test: {test_min}")
        print(f"Silver: {df.count()} lignes; éligible Gold: {output.count()}")
        output.groupBy("split","is_cancelled").count().orderBy("split","is_cancelled").show()
        print("Prédicteurs du vecteur features: "+", ".join(numeric+["customer_state_ohe"]))
        output.write.format("delta").mode("errorifexists").save(str(ALL))
        output.filter(col("split")=="train").write.format("delta").mode("errorifexists").save(str(TRAIN))
        output.filter(col("split")=="test").write.format("delta").mode("errorifexists").save(str(TEST))
        print(f"Écritures terminées: {ALL}, {TRAIN}, {TEST}")
    finally: spark.stop()
if __name__=="__main__": main()