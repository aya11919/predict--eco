"""Entraîne et compare des classifieurs Spark ML sur Gold Olist v2.
Hypothèse métier: prédiction au checkout, après constitution du panier et paiement.
Le périmètre exclut les commandes annulées avant article. Seul le vecteur Gold `features`
est transmis aux modèles; les identifiants, la cible et la date brute sont exclus.
Le test chronologique est réservé à l'évaluation finale, sans réglage de seuil.
"""
from pathlib import Path
import json, math, random
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, sum as spark_sum, udf
from pyspark.ml.linalg import VectorUDT, SparseVector, DenseVector
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

ROOT=Path("/opt/project")
TRAIN_PATH=ROOT/"data/lakehouse/gold/v2_train_chronological"
TEST_PATH=ROOT/"data/lakehouse/gold/v2_test_chronological"
MODEL_DIR=ROOT/"data/models/v2/best_pipeline"
METRICS_FILE=ROOT/"data/models/v2/metrics.json"
PREDICTIONS=ROOT/"data/lakehouse/gold/v2_predictions"
LABEL="is_cancelled"; FEATURES="features"; DATE="order_purchase_timestamp"
FORBIDDEN={"order_id","customer_id","customer_city",LABEL,DATE}


def restore_vector(df):
    """Delta sérialise parfois VectorUDT en struct SQL; reconstituer le même vecteur."""
    dt=df.schema[FEATURES].dataType
    if isinstance(dt,VectorUDT): return df
    if all(field in dt.fieldNames() for field in ("type","size","indices","values")):
        def decode(v):
            if v is None: return None
            if int(v["type"])==0: return SparseVector(int(v["size"]),list(v["indices"] or []),list(v["values"] or []))
            return DenseVector(list(v["values"] or []))
        decode_udf=udf(decode,VectorUDT())
        return df.withColumn(FEATURES,decode_udf(col(FEATURES)))
    raise TypeError(f"Format de features non reconnu: {dt}")


def positive_probability(value):
    """Extrait P(classe 1) des tableaux NumPy ou des vecteurs sérialisés Spark."""
    if value is None: return None
    # UDF Spark peut remettre VectorUDT sous forme ndarray dense.
    if hasattr(value, "shape") or isinstance(value, (list, tuple)):
        return float(value[1]) if len(value)>1 else 0.0
    if hasattr(value, "asDict"): value=value.asDict(recursive=True)
    kind=int(value["type"]); values=value["values"] or []
    if kind==0:
        indices=value["indices"] or []
        try: return float(values[list(indices).index(1)])
        except ValueError: return 0.0
    return float(values[1]) if len(values)>1 else 0.0

probability_one=udf(positive_probability,DoubleType())
def binary_metrics(df, threshold=0.5):
    scored=df.withColumn("pred_custom",(probability_one(col("probability"))>=lit(float(threshold))).cast("int"))
    agg=scored.agg(
        spark_sum(((col(LABEL)==1)&(col("pred_custom")==1)).cast("long")).alias("tp"),
        spark_sum(((col(LABEL)==0)&(col("pred_custom")==1)).cast("long")).alias("fp"),
        spark_sum(((col(LABEL)==1)&(col("pred_custom")==0)).cast("long")).alias("fn"),
        spark_sum(((col(LABEL)==0)&(col("pred_custom")==0)).cast("long")).alias("tn")).first()
    tp,fp,fn,tn=[int(x or 0) for x in agg]
    precision=tp/(tp+fp) if tp+fp else 0.0; recall=tp/(tp+fn) if tp+fn else 0.0
    f1=2*precision*recall/(precision+recall) if precision+recall else 0.0
    return {"precision":precision,"recall":recall,"f1_class_1":f1,"confusion_matrix":{"tn":tn,"fp":fp,"fn":fn,"tp":tp}}


def aucs(df):
    pr=BinaryClassificationEvaluator(labelCol=LABEL,rawPredictionCol="rawPrediction",metricName="areaUnderPR").evaluate(df)
    roc=BinaryClassificationEvaluator(labelCol=LABEL,rawPredictionCol="rawPrediction",metricName="areaUnderROC").evaluate(df)
    return {"pr_auc":float(pr),"roc_auc":float(roc)}


def add_class_weights(train):
    counts={int(r[LABEL]):int(r["count"]) for r in train.groupBy(LABEL).count().collect()}
    if set(counts)!={0,1}: raise ValueError(f"Le train d'ajustement doit contenir les deux classes: {counts}")
    total=sum(counts.values())
    # Poids inverse de fréquence: poids moyen par classe équilibré.
    return train.withColumn("classWeight",when(col(LABEL)==1,lit(total/(2.0*counts[1]))).otherwise(lit(total/(2.0*counts[0])))),counts


def choose_f1_threshold(validation):
    """Balayage F1 en mémoire sur scores de validation, sans action Spark par seuil."""
    pairs=[(float(r["p"]),int(r[LABEL])) for r in validation.select(probability_one(col("probability")).alias("p"),col(LABEL)).collect()]
    if not pairs: raise ValueError("Validation vide pour le réglage du seuil")
    pairs.sort(key=lambda x:x[0],reverse=True)
    positives=sum(y for _,y in pairs); tp=0; fp=0; best_f1=-1.0; best_recall=-1.0; best_threshold=0.5; i=0
    while i<len(pairs):
        threshold=pairs[i][0]; j=i
        while j<len(pairs) and pairs[j][0]==threshold:
            if pairs[j][1]==1: tp+=1
            else: fp+=1
            j+=1
        fn=positives-tp; precision=tp/(tp+fp) if tp+fp else 0.0; recall=tp/positives if positives else 0.0
        f1=2*precision*recall/(precision+recall) if precision+recall else 0.0
        if (f1,recall,-threshold)>(best_f1,best_recall,-best_threshold): best_f1,best_recall,best_threshold=f1,recall,threshold
        i=j
    return best_threshold

def main():
    for path in (MODEL_DIR, METRICS_FILE.parent, PREDICTIONS):
        if path.exists(): raise FileExistsError(f"Sortie existante; refus d'écraser: {path}")
    for path in (TRAIN_PATH,TEST_PATH):
        if not path.is_dir(): raise FileNotFoundError(f"Gold Delta manquante: {path}")
    spark=(SparkSession.builder.appName("Olist-Train-Models-v2")
      .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
    try:
        train_all=restore_vector(spark.read.format("delta").load(str(TRAIN_PATH))); test=restore_vector(spark.read.format("delta").load(str(TEST_PATH)))
        for name,df in (("train",train_all),("test",test)):
            missing={FEATURES,LABEL,DATE,"order_id"}-set(df.columns)
            if missing: raise ValueError(f"{name}: colonnes absentes: {sorted(missing)}")
            if not isinstance(df.schema[FEATURES].dataType,VectorUDT): raise TypeError(f"{name}: features doit être un VectorUDT après restauration; type reçu={df.schema[FEATURES].dataType}")
            print(f"{name}: {df.count()} lignes; classes:"); df.groupBy(LABEL).count().orderBy(LABEL).show()
        attrs=train_all.schema[FEATURES].metadata.get("ml_attr",{}).get("attrs",{})
        feature_names={item.get("name") for group in attrs.values() for item in group}
        if FORBIDDEN & feature_names:
            raise ValueError("Une colonne interdite est intégrée aux attributs du vecteur features: "+str(FORBIDDEN & feature_names))
        # Vérifier l'ordre temporel global avant partition interne.
        max_train=train_all.agg({DATE:"max"}).first()[0]; min_test=test.agg({DATE:"min"}).first()[0]
        if max_train>=min_test: raise ValueError(f"Partitions Gold non chronologiques: max train={max_train}, min test={min_test}")
        # Derniers ~20% des dates train = validation; aucun accès au test pour ce réglage.
        cut=train_all.approxQuantile("purchase_epoch_days",[0.8],0.001)[0]
        fit_raw=train_all.filter(col("purchase_epoch_days")<=lit(cut)); valid=train_all.filter(col("purchase_epoch_days")>lit(cut))
        if fit_raw.count()==0 or valid.count()==0: raise ValueError("Split interne fit/validation vide")
        fit,counts=add_class_weights(fit_raw); fit=fit.cache(); valid=valid.cache(); test=test.cache(); print(f"Train d'ajustement classes: {counts}; validation={valid.count()}; dates fit max={fit.agg({DATE:'max'}).first()[0]}, validation min={valid.agg({DATE:'min'}).first()[0]}")
        if fit.agg({DATE:"max"}).first()[0]>=valid.agg({DATE:"min"}).first()[0]: raise ValueError("Split interne non chronologique")
        # Baselines déterministes calculés sur validation/test; le hasard est une référence PR-AUC = prévalence.
        models={
          "logistic_regression":LogisticRegression(featuresCol=FEATURES,labelCol=LABEL,weightCol="classWeight",maxIter=60),
          "random_forest":RandomForestClassifier(featuresCol=FEATURES,labelCol=LABEL,weightCol="classWeight",numTrees=30,maxDepth=5,featureSubsetStrategy="sqrt",seed=42),
          "gbt":GBTClassifier(featuresCol=FEATURES,labelCol=LABEL,weightCol="classWeight",maxIter=20,maxDepth=3,seed=42)
        }
        evaluated=[]
        for name,estimator in models.items():
            print(f"Entraînement {name}")
            pipeline=Pipeline(stages=[estimator]); fitted=pipeline.fit(fit)
            val_pred=fitted.transform(valid).cache(); val_auc=aucs(val_pred); threshold=choose_f1_threshold(val_pred); val_custom=binary_metrics(val_pred,threshold)
            test_pred=fitted.transform(test).cache(); test_auc=aucs(test_pred); test_half=binary_metrics(test_pred,0.5)
            evaluated.append({"name":name,"pipeline":fitted,"validation_auc":val_auc,"threshold":threshold,"validation_at_threshold":val_custom,"test_auc":test_auc,"test_at_0_5":test_half})
            print(f"{name} validation: {val_auc}, seuil F1={threshold:.6f}, métriques={val_custom}")
            print(f"{name} test (seuil fixe 0.5, évaluation seulement): {test_auc}, {test_half}")
            from experiment_tracking import track_candidate
            track_candidate(name, fitted, estimator, {**val_auc, **val_custom}, threshold)
            val_pred.unpersist(); test_pred.unpersist()
        best=max(evaluated,key=lambda x:(x["validation_auc"]["pr_auc"],x["validation_at_threshold"]["f1_class_1"]))
        # Seuils de risque tirés des quantiles de probabilité sur validation du modèle retenu.
        val_best=best["pipeline"].transform(valid).select(probability_one(col("probability")).alias("p")).cache()
        q=val_best.approxQuantile("p",[0.80,0.95],0.001); low_cap=float(q[0]); high_cap=float(q[1])
        test_scored=best["pipeline"].transform(test)
        p=probability_one(col("probability"))
        final=test_scored.withColumn("prediction",(p>=lit(best["threshold"])).cast("double"))\
          .withColumn("probability_cancel",p)\
          .withColumn("risk_level",when(p>=lit(high_cap),lit("élevé")).when(p>=lit(low_cap),lit("moyen")).otherwise(lit("faible")))\
          .select("order_id",DATE,LABEL,"prediction","probability_cancel","risk_level")
        # Résultats seuil choisi sur validation; aucune optimisation avec test.
        final_metrics={"selected_model":best["name"],"validation_threshold_f1":best["threshold"],"risk_quantiles_validation":{"p80":low_cap,"p95":high_cap},"validation":{**best["validation_auc"],**best["validation_at_threshold"]},"test":{**best["test_auc"],**binary_metrics(best["pipeline"].transform(test),best["threshold"])},"test_default_threshold_0_5":{**best["test_auc"],**best["test_at_0_5"]},"baselines":{"always_zero_f1":0.0,"test_positive_rate":float(test.filter(col(LABEL)==1).count()/test.count()),"random_pr_auc_reference":float(test.filter(col(LABEL)==1).count()/test.count())},"counts":{"fit":fit.count(),"validation":valid.count(),"test":test.count()},"dates":{"max_train":str(max_train),"min_test":str(min_test)}}
        # Préparer les répertoires uniquement après calculs réussis; toutes les destinations doivent être neuves.
        MODEL_DIR.parent.mkdir(parents=True,exist_ok=False); PREDICTIONS.parent.mkdir(parents=True,exist_ok=True)
        best["pipeline"].write().save(str(MODEL_DIR))
        final.write.format("delta").mode("errorifexists").save(str(PREDICTIONS))
        METRICS_FILE.write_text(json.dumps(final_metrics,indent=2,ensure_ascii=False),encoding="utf-8")
        print("Modèle retenu (PR-AUC validation):",best["name"]); print("Métriques JSON:",METRICS_FILE); print("Prédictions Delta:",PREDICTIONS)
        final.groupBy("risk_level").count().show()
        # Importance RF/GBT: le meilleur modèle est affiché si applicable.
        classifier=best["pipeline"].stages[-1]
        if hasattr(classifier,"featureImportances"):
            print("Importance des features encodées:",classifier.featureImportances)
        elif hasattr(classifier,"coefficients"):
            print("Coefficients LR:",classifier.coefficients)
        val_best.unpersist()
    finally: spark.stop()
if __name__=="__main__": main()
