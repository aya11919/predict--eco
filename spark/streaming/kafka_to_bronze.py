"""Ingestion Kafka vers Delta Bronze. Le checkpoint conserve les offsets.
Le replay Olist reste brut dans Bronze. Les identifiants et labels ne doivent pas
servir de features. Les doublons métier éventuels seront traités en Silver.
"""
import argparse
from pathlib import Path
from stream_metrics import await_stream
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit

ROOT = Path('/opt/project')
BRONZE = ROOT / 'data/lakehouse/bronze/ecommerce_orders_kafka'
CHECKPOINT = ROOT / 'data/checkpoints/ecommerce_orders_kafka_bronze'


def main():
    parser = argparse.ArgumentParser(description='Kafka vers Delta Bronze')
    parser.add_argument('--bootstrap', default='kafka:9092')
    parser.add_argument('--topic', default='ecommerce_orders')
    parser.add_argument('--continuous', action='store_true', help='Attendre les nouveaux messages')
    parser.add_argument('--validate', action='store_true', help='Lire Bronze sans écrire')
    args = parser.parse_args()
    spark = (SparkSession.builder.appName('Olist-Kafka-Bronze')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        if args.validate:
            if not BRONZE.is_dir():
                raise FileNotFoundError(f'Bronze absente : {BRONZE}')
            data = spark.read.format('delta').load(str(BRONZE))
            total = data.count()
            offsets = data.select('topic', 'partition', 'offset').distinct().count()
            print(f'Bronze : {BRONZE}; lignes={total}; offsets uniques={offsets}')
            data.groupBy('topic', 'partition').count().show(truncate=False)
            data.select('topic', 'partition', 'offset', 'kafka_timestamp', 'source_system').show(5, truncate=False)
            if total != offsets:
                raise ValueError('Offsets Kafka dupliqués dans Bronze')
            return
        if BRONZE.exists() != CHECKPOINT.exists():
            raise RuntimeError('Bronze et checkpoint doivent exister ensemble pour reprendre le flux.')
        messages = (spark.readStream.format('kafka')
                    .option('kafka.bootstrap.servers', args.bootstrap)
                    .option('subscribe', args.topic)
                    .option('startingOffsets', 'earliest')
                    .load())
        # Conserver le message original et les coordonnées Kafka pour la traçabilité.
        bronze = messages.select(col('key').cast('string').alias('message_key'),
                                 col('value').cast('string').alias('payload'),
                                 'topic', 'partition', 'offset',
                                 col('timestamp').alias('kafka_timestamp'))
        bronze = (bronze.withColumn('ingestion_timestamp', current_timestamp())
                  .withColumn('source_system', lit('kafka_olist_replay')))
        writer = (bronze.writeStream.format('delta').outputMode('append')
                  .option('checkpointLocation', str(CHECKPOINT))
                  .option('path', str(BRONZE)))
        query = writer.trigger(processingTime='15 seconds').start() if args.continuous else writer.trigger(availableNow=True).start()
        await_stream(query, 'bronze', args.continuous)
        print(f'Flux terminé. Bronze : {BRONZE}; checkpoint : {CHECKPOINT}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()