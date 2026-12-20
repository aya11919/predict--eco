"""Vérifie la table versionnée des prédictions test Olist."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
P=Path("/opt/project/data/lakehouse/gold/v1_predictions")
EXPECTED=19465

def main():
    spark=(SparkSession.builder.appName("Verify-Olist-Predictions-v1")
          .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
          .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
    try:
        if not P.is_dir(): raise FileNotFoundError(f"Table absente: {P}")
        df=spark.read.format("delta").load(str(P)); n=df.count()
        required={"order_id","order_purchase_timestamp","is_cancelled","prediction","probability_cancel","risk_level"}
        missing=required-set(df.columns)
        dup=n-df.select("order_id").distinct().count()
        badprob=df.filter(col("probability_cancel").isNull()|(col("probability_cancel")<0)|(col("probability_cancel")>1)).count()
        badrisk=df.filter(col("risk_level").isNull()|(~col("risk_level").isin("faible","moyen","élevé"))).count()
        print(f"lignes={n}; doublons_order_id={dup}; probabilités_invalides={badprob}; risques_invalides={badrisk}; colonnes_absentes={sorted(missing)}")
        if n!=EXPECTED or dup or badprob or badrisk or missing: raise AssertionError("Validation prédictions échouée")
        print("Validation prédictions: PASS")
    finally: spark.stop()
if __name__=="__main__": main()