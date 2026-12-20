"""Publie les agrégats de prédictions Delta dans PostgreSQL pour Superset."""
from pyspark.sql import SparkSession, functions as F
import os

spark = (SparkSession.builder.appName('Olist-Superset-Serving')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .getOrCreate())
try:
    data = spark.read.format('delta').load('/opt/project/data/lakehouse/gold/stream_predictions_v2')
    summary = (data.withColumn('purchase_date', F.to_date('order_purchase_timestamp'))
               .groupBy('purchase_date', 'risk_level')
               .agg(F.count('*').alias('order_count'), F.sum(F.col('prediction').cast('long')).alias('alert_count'),
                    F.avg('probability_cancel').alias('mean_score')))
    (summary.write.format('jdbc').option('url', 'jdbc:postgresql://olist-postgres:5432/olist_analytics')
     .option('dbtable', 'olist_risk_daily').option('user', 'olist')
     .option('password', os.environ['OLIST_DB_PASSWORD'])
     .option('driver', 'org.postgresql.Driver').mode('overwrite').save())
    print('Agrégats publiés dans olist_risk_daily')
finally:
    spark.stop()