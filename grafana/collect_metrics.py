"""Publie des mesures opérationnelles dérivées des tables Delta du flux."""
import os
import time
import uuid
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path('/opt/project/data/lakehouse')
BRONZE = ROOT / 'bronze/ecommerce_orders_kafka'
SILVER = ROOT / 'silver/ecommerce_orders_kafka'
PRED = ROOT / 'gold/stream_predictions_v2'
REJECTS = ROOT / 'quarantine/ecommerce_orders_kafka'
URL = 'jdbc:postgresql://olist-postgres:5432/olist_analytics'



def publish_metrics(frame, spark, props):
    # Spark écrit d'abord une table temporaire dédiée à cette collecte.
    # PostgreSQL publie ensuite les lignes en une seule transaction.
    stage = 'olist_metrics_stage_' + uuid.uuid4().hex
    frame.coalesce(1).write.jdbc(URL, stage, mode='errorifexists', properties=props)
    jprops = spark._jvm.java.util.Properties()
    jprops.setProperty('user', props['user'])
    jprops.setProperty('password', props['password'])
    conn = spark._jvm.org.postgresql.Driver().connect(URL, jprops)
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        try:
            stmt.execute('CREATE TABLE IF NOT EXISTS olist_stream_metrics (LIKE ' + stage + ' INCLUDING ALL)')
            stmt.execute('DELETE FROM olist_stream_metrics')
            stmt.execute('INSERT INTO olist_stream_metrics SELECT * FROM ' + stage)
            stmt.execute('DROP TABLE ' + stage)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            stmt.close()
    finally:
        conn.close()

def main():
    spark = (SparkSession.builder.appName('Olist-Metrics-Collector')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.shuffle.partitions', '8').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    props = {'user':'olist', 'password':os.environ['OLIST_DB_PASSWORD'], 'driver':'org.postgresql.Driver'}
    start = time.monotonic()
    status = 'ok'
    try:
        bronze = spark.read.format('delta').load(str(BRONZE))
        base = (bronze.withColumn('time', F.date_trunc('minute', 'kafka_timestamp'))
                .withColumn('lag_seconds', F.col('ingestion_timestamp').cast('double') - F.col('kafka_timestamp').cast('double'))
                .groupBy('time').agg(F.count('*').alias('kafka_events'), F.avg('lag_seconds').alias('mean_ingestion_seconds'),
                                     F.max('lag_seconds').alias('max_ingestion_seconds')))
        if (SILVER / '_delta_log').is_dir():
            silver = spark.read.format('delta').load(str(SILVER)).select('order_id','kafka_timestamp').dropDuplicates(['order_id'])
            if (PRED / '_delta_log').is_dir():
                pred = spark.read.format('delta').load(str(PRED)).select('order_id').distinct().withColumn('predicted', F.lit(1))
                silver = silver.join(pred, 'order_id', 'left')
            else:
                silver = silver.withColumn('predicted', F.lit(0))
            counts = (silver.withColumn('time', F.date_trunc('minute','kafka_timestamp')).groupBy('time')
                      .agg(F.count('*').alias('silver_orders'), F.sum(F.coalesce('predicted',F.lit(0))).alias('predictions')))
            base = base.join(counts, 'time', 'left')
        else:
            base = base.withColumn('silver_orders', F.lit(0)).withColumn('predictions', F.lit(0))
        if (REJECTS / '_delta_log').is_dir():
            rejects = (spark.read.format('delta').load(str(REJECTS)).withColumn('time', F.date_trunc('minute','kafka_timestamp'))
                       .groupBy('time').agg(F.count('*').alias('rejected')))
            base = base.join(rejects, 'time', 'left')
        else:
            base = base.withColumn('rejected', F.lit(0))
        base = base.fillna({'silver_orders':0,'predictions':0,'rejected':0})
        publish_metrics(base, spark, props)
    except Exception:
        status = 'error'
        raise
    finally:
        try:
            elapsed = float(time.monotonic() - start)
            run = spark.createDataFrame([(status, elapsed)], 'status string, duration_seconds double').withColumn('run_at', F.current_timestamp())
            run.write.jdbc(URL, 'olist_monitor_runs', mode='append', properties=props)
        finally:
            spark.stop()


if __name__ == '__main__': main()