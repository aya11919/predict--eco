"""Prédictions du replay Kafka avec le modèle GBT v1 et le schéma Gold v2."""
import argparse
import json
from pathlib import Path
from stream_metrics import await_stream
from pyspark.ml import PipelineModel
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path('/opt/project')
SILVER = ROOT / 'data/lakehouse/silver/ecommerce_orders_kafka'
GOLD_REFERENCE = ROOT / 'data/lakehouse/gold/v2_train_chronological'
MODEL = ROOT / 'data/models/v1/best_pipeline'
METRICS = ROOT / 'data/models/v1/metrics.json'
OUTPUT = ROOT / 'data/lakehouse/gold/stream_predictions_v2'
CHECKPOINT = ROOT / 'data/checkpoints/stream_predictions_v2'


def feature_layout(spark):
    schema = spark.read.format('delta').load(str(GOLD_REFERENCE)).schema
    attrs = schema['features'].metadata.get('ml_attr', {}).get('attrs', {})
    layout = sorted((int(a['idx']), a['name']) for group in attrs.values() for a in group)
    if not layout or [i for i, _ in layout] != list(range(len(layout))):
        raise ValueError('Métadonnées features Gold absentes ou non contiguës')
    return [name for _, name in layout]


def add_features(df, layout):
    date = F.col('order_purchase_timestamp')
    df = (df.withColumn('freight_ratio', F.when(F.col('items_amount') > 0, F.col('freight_amount') / F.col('items_amount')).otherwise(0.0))
          .withColumn('avg_item_price', F.when(F.col('item_count') > 0, F.col('items_amount') / F.col('item_count')).otherwise(0.0))
          .withColumn('purchase_month', F.month(date).cast('double'))
          .withColumn('purchase_day_of_week', F.dayofweek(date).cast('double'))
          .withColumn('purchase_day_of_month', F.dayofmonth(date).cast('double'))
          .withColumn('purchase_hour', F.hour(date).cast('double'))
          .withColumn('purchase_epoch_days', F.unix_timestamp(date) / F.lit(86400.0)))
    numeric = [name for name in layout if not name.startswith('customer_state_ohe_')]
    states = {name[len('customer_state_ohe_'):]: i for i, name in enumerate(layout)
              if name.startswith('customer_state_ohe_')}
    if not states or '__unknown' not in states:
        raise ValueError('Encodage customer_state Gold non reconnu')
    unknown = states['__unknown']
    numeric_indices = [layout.index(name) for name in numeric]
    def assemble(*values):
        state = (values[-1] or '').strip().lower()
        idx = states.get(state, unknown)
        entries = [(i, float(v)) for i, v in zip(numeric_indices, values[:-1]) if v is not None and float(v) != 0.0]
        entries.append((idx, 1.0))
        return Vectors.sparse(len(layout), sorted(entries))
    make_vector = F.udf(assemble, VectorUDT())
    return df.withColumn('features', make_vector(*[F.col(c) for c in numeric], F.col('customer_state')))


def positive_probability(v):
    return float(v[1]) if v is not None else None


probability_one = F.udf(positive_probability, T.DoubleType())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--continuous', action='store_true')
    parser.add_argument('--validate', action='store_true')
    args = parser.parse_args()
    spark = (SparkSession.builder.appName('Olist-Streaming-Predictions-v2')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .config('spark.sql.shuffle.partitions', '8').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        if args.validate:
            result = spark.read.format('delta').load(str(OUTPUT))
            n = result.count()
            duplicates = n - result.select('order_id').distinct().count()
            invalid = result.filter(F.col('probability_cancel').isNull() | ~F.col('probability_cancel').between(0, 1) |
                                    F.col('risk_level').isNull() | ~F.col('risk_level').isin('faible','moyen','élevé') | F.col('prediction_timestamp').isNull()).count()
            print(f'Prédictions={n}; doublons={duplicates}; invalides={invalid}')
            result.groupBy('risk_level').count().show()
            if duplicates or invalid: raise AssertionError('Validation des prédictions échouée')
            return
        layout = feature_layout(spark)
        model = PipelineModel.load(str(MODEL))
        metrics = json.loads(METRICS.read_text(encoding='utf-8'))
        threshold = float(metrics['validation_threshold_f1'])
        p80 = float(metrics['risk_quantiles_validation']['p80'])
        p95 = float(metrics['risk_quantiles_validation']['p95'])
        # Les MERGE Silver peuvent réécrire des fichiers. Les lignes déjà vues sont dédupliquées à la sortie.
        source = spark.readStream.format('delta').option('ignoreChanges', 'true').load(str(SILVER))
        eligible = source.filter((F.col('item_count') > 0) & (F.col('payment_count') > 0) & (F.col('payment_amount') > 0))
        def process(batch, batch_id):
            if not batch.take(1): return
            inputs = add_features(batch, layout)
            scored = model.transform(inputs).withColumn('probability_cancel', probability_one(F.col('probability')))
            result = (scored.withColumn('prediction', (F.col('probability_cancel') >= threshold).cast('double'))
                      .withColumn('risk_level', F.when(F.col('probability_cancel') >= p95, 'élevé')
                                  .when(F.col('probability_cancel') >= p80, 'moyen').otherwise('faible'))
                      .withColumn('prediction_timestamp', F.current_timestamp())
                      .select('order_id','order_purchase_timestamp','prediction','probability_cancel','risk_level','prediction_timestamp'))
            if not (OUTPUT / '_delta_log').is_dir():
                if OUTPUT.exists(): raise RuntimeError(f'Chemin non Delta existant : {OUTPUT}')
                result.write.format('delta').mode('errorifexists').save(str(OUTPUT))
            else:
                session = result.sparkSession
                view = 'new_olist_predictions'
                result.createOrReplaceTempView(view)
                try:
                    session.sql(f'MERGE INTO delta.`{OUTPUT}` t USING {view} s ON t.order_id = s.order_id WHEN NOT MATCHED THEN INSERT *')
                finally:
                    session.catalog.dropTempView(view)
            print(f'Lot {batch_id} enregistré dans {OUTPUT}')
        writer = eligible.writeStream.foreachBatch(process).option('checkpointLocation', str(CHECKPOINT))
        query = writer.trigger(processingTime='15 seconds').start() if args.continuous else writer.trigger(availableNow=True).start()
        await_stream(query, 'prediction', args.continuous)
        print(f'Prédictions terminées : {OUTPUT}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()