"""Transforme le replay Kafka Bronze en Silver Delta, avec rejets traçables."""
import argparse
from pathlib import Path
from stream_metrics import await_stream

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F, types as T

ROOT = Path('/opt/project')
BRONZE = ROOT / 'data/lakehouse/bronze/ecommerce_orders_kafka'
SILVER = ROOT / 'data/lakehouse/silver/ecommerce_orders_kafka'
REJECTS = ROOT / 'data/lakehouse/quarantine/ecommerce_orders_kafka'
CHECKPOINT = ROOT / 'data/checkpoints/ecommerce_orders_kafka_silver'
FIELDS = ['order_id','customer_id','order_purchase_timestamp','is_cancelled','item_count',
          'items_amount','freight_amount','payment_amount','payment_count','customer_city','customer_state']
SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in FIELDS])
KEYS = ['topic', 'partition', 'offset']


def transform(df):
    parsed = df.withColumn('record', F.from_json('payload', SCHEMA))
    for c in FIELDS:
        parsed = parsed.withColumn(c, F.trim(F.col('record.' + c)))
    parsed = parsed.withColumn('_raw_label', F.col('is_cancelled'))
    parsed = (parsed.drop('record')
              .withColumn('order_purchase_timestamp', F.expr('try_cast(order_purchase_timestamp as timestamp)')))
    for c in ('is_cancelled', 'item_count', 'payment_count'):
        parsed = parsed.withColumn(c, F.expr(f'try_cast({c} as int)'))
    for c in ('items_amount', 'freight_amount', 'payment_amount'):
        parsed = parsed.withColumn(c, F.expr(f'try_cast({c} as double)'))
    parsed = parsed.withColumn('customer_state', F.upper('customer_state'))
    # Une cause explicite est conservée pour chaque rejet.
    reason = (F.when(F.col('order_id').isNull() | ~F.col('order_id').rlike('^[0-9a-fA-F]{32}$'), 'order_id_invalide')
              .when(F.col('customer_id').isNull() | ~F.col('customer_id').rlike('^[0-9a-fA-F]{32}$'), 'customer_id_invalide')
              .when(F.col('order_purchase_timestamp').isNull(), 'date_invalide')
              .when(F.col('_raw_label').isNotNull() & (F.col('_raw_label') != '') &
                    (F.col('is_cancelled').isNull() | ~F.col('is_cancelled').isin(0, 1)), 'cible_invalide'))
    for c in ('item_count', 'payment_count', 'items_amount', 'freight_amount', 'payment_amount'):
        bad = F.col(c).isNull() | (F.col(c) < 0)
        if c.endswith('amount'):
            bad = bad | F.isnan(F.col(c)) | (F.abs(F.col(c)) == float('inf'))
        reason = reason.when(bad, F.lit(c + '_invalide'))
    return parsed.withColumn('rejection_reason', reason).drop('_raw_label')


def upsert(spark, df, path, keys):
    if not df.take(1):
        return
    if not (path / '_delta_log').is_dir():
        if path.exists():
            raise RuntimeError(f'Chemin existant non Delta : {path}')
        df.write.format('delta').mode('errorifexists').save(str(path))
    else:
        session = df.sparkSession
        condition = ' AND '.join(f't.`{k}` = s.`{k}`' for k in keys)
        view = 'incoming_olist_batch'
        df.createOrReplaceTempView(view)
        try:
            session.sql(f'MERGE INTO delta.`{path}` t USING {view} s ON {condition} WHEN NOT MATCHED THEN INSERT *')
        finally:
            session.catalog.dropTempView(view)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--continuous', action='store_true')
    parser.add_argument('--validate', action='store_true')
    args = parser.parse_args()
    spark = (SparkSession.builder.appName('Olist-Kafka-Silver')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        if args.validate:
            bronze = spark.read.format('delta').load(str(BRONZE))
            silver = spark.read.format('delta').load(str(SILVER))
            n = silver.count()
            duplicates = n - silver.select('order_id').distinct().count()
            invalid = silver.filter(F.col('rejection_reason').isNotNull()).count()
            null_ids = silver.filter(F.col('order_id').isNull()).count()
            print(f'Bronze={bronze.count()}; Silver={n}; doublons={duplicates}; invalides={invalid}; ID nuls={null_ids}')
            silver.groupBy('is_cancelled').count().show()
            print("Rejets présents :", (REJECTS / "_delta_log").is_dir())
            if duplicates or invalid or null_ids:
                raise AssertionError('Contrôle Silver échoué')
            return
        if not BRONZE.is_dir():
            raise FileNotFoundError(f'Bronze absente : {BRONZE}')
        source = spark.readStream.format('delta').load(str(BRONZE))
        cleaned = transform(source)

        def process_batch(batch, batch_id):
            batch = batch.persist()
            try:
                total = batch.count()
                if not total:
                    return
                rejected = batch.filter(F.col('rejection_reason').isNotNull())
                valid = batch.filter(F.col('rejection_reason').isNull())
                # Une seule occurrence par ID dans le micro-lot, la première selon Kafka.
                order = Window.partitionBy('order_id').orderBy('kafka_timestamp', 'topic', 'partition', 'offset')
                unique = valid.withColumn('_rank', F.row_number().over(order)).filter('_rank = 1').drop('_rank')
                valid_n, rejected_n, unique_n = valid.count(), rejected.count(), unique.count()
                upsert(spark, rejected, REJECTS, KEYS)
                # MERGE ignore les order_id déjà présents dans Silver lors d'un rejeu.
                upsert(spark, unique, SILVER, ['order_id'])
                print(f'Lot {batch_id} : reçus={total}, valides={valid_n}, rejets={rejected_n}, doublons du lot={valid_n-unique_n}')
            finally:
                batch.unpersist()

        writer = cleaned.writeStream.foreachBatch(process_batch).option('checkpointLocation', str(CHECKPOINT))
        query = writer.trigger(processingTime='15 seconds').start() if args.continuous else writer.trigger(availableNow=True).start()
        await_stream(query, 'silver', args.continuous)
        print(f'Silver terminée : {SILVER}; checkpoint : {CHECKPOINT}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()