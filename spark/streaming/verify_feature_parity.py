"""Compare les features du flux aux features Gold historiques pour les mêmes IDs."""
from pyspark.sql import SparkSession, functions as F, types as T
from predict_silver import ROOT, SILVER, GOLD_REFERENCE, feature_layout, add_features


def unpack(v):
    if v is None: return None
    if hasattr(v, 'toArray'): return list(v.toArray())
    if hasattr(v, 'shape') or isinstance(v, (list, tuple)) and not hasattr(v, 'asDict'):
        return list(v)
    if hasattr(v, 'asDict'): v = v.asDict(recursive=True)
    values = list(v['values'] or [])
    if int(v['type']) == 1: return values
    result = [0.0] * int(v['size'])
    for i, x in zip(v['indices'] or [], values): result[int(i)] = float(x)
    return result


def max_error(a, b):
    x, y = unpack(a), unpack(b)
    if x is None or y is None or len(x) != len(y): return float('inf')
    return max((abs(float(i) - float(j)) for i, j in zip(x, y)), default=0.0)


def main():
    spark = (SparkSession.builder.appName('Olist-Feature-Parity')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        reference = spark.read.format('delta').load(str(ROOT / 'data/lakehouse/gold/v2_cancellation_features')).select('order_id', F.col('features').alias('reference'))
        silver = spark.read.format('delta').load(str(SILVER))
        actual = add_features(silver, feature_layout(spark)).select('order_id', 'features')
        joined = actual.join(reference, 'order_id', 'inner')
        error = F.udf(max_error, T.DoubleType())
        checked = joined.withColumn('error', error('features', 'reference'))
        stats = checked.agg(F.count('*').alias('n'), F.max('error').alias('max_error'),
                            F.sum(F.when(F.col('error') > 1e-9, 1).otherwise(0)).alias('different')).first()
        print(f'Correspondances={stats.n}; écart maximal={stats.max_error}; vecteurs différents={stats.different}')
        if not stats.n or stats.different: raise AssertionError('Parité des features non vérifiée')
        print('Parité features : PASS')
    finally: spark.stop()


if __name__ == '__main__': main()