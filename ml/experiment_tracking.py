"""Journalisation MLflow optionnelle des entraînements Spark."""
import os


def track_candidate(name, model, estimator, validation, threshold):
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        return
    import mlflow
    import mlflow.spark

    mlflow.set_experiment("olist-model-comparison")
    with mlflow.start_run(run_name=name):
        mlflow.log_param("classifier", name)
        mlflow.log_param("validation_f1_threshold", threshold)
        for param, value in estimator.extractParamMap().items():
            mlflow.log_param(param.name, str(value)[:500])
        for key, value in validation.items():
            if isinstance(value, (int, float)):
                mlflow.log_metric("validation_" + key, float(value))
            elif key == "confusion_matrix":
                for cell, count in value.items():
                    mlflow.log_metric("validation_" + cell, float(count))
        mlflow.spark.log_model(model, artifact_path="model",
                               pip_requirements=["pyspark==3.5.3", "numpy==1.26.4", "pandas==2.1.4"])
