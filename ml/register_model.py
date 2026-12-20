"""Enregistre le modèle v1 existant dans MLflow sans réentraîner."""
import hashlib
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

ROOT = Path("/opt/project")
MODEL = ROOT / "data/models/v1/best_pipeline"
METRICS = ROOT / "data/models/v1/metrics.json"
NAME = "olist-cancellation"


def fingerprint():
    digest = hashlib.sha256(METRICS.read_bytes())
    for path in sorted(MODEL.rglob("*")):
        if path.is_file() and not path.name.startswith("."):
            digest.update(str(path.relative_to(MODEL)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def main():
    global MODEL, METRICS
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", choices=("v1", "v2"), default="v1")
    version = parser.parse_args().version
    MODEL = ROOT / f"data/models/{version}/best_pipeline"
    METRICS = ROOT / f"data/models/{version}/metrics.json"
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    if not os.environ.get("MLFLOW_TRACKING_URI"):
        raise RuntimeError("MLFLOW_TRACKING_URI doit être défini")
    if not MODEL.is_dir() or not METRICS.is_file():
        raise FileNotFoundError("Modèle v1 ou métriques absents")
    spark = SparkSession.builder.appName("Olist-Register").getOrCreate()
    try:
        client = MlflowClient()
        experiment = mlflow.set_experiment("olist-registered-models")
        digest = fingerprint()
        runs = client.search_runs([experiment.experiment_id],
                                  filter_string=f"tags.source_fingerprint = '{digest}'",
                                  order_by=["attributes.start_time DESC"])
        if runs:
            run_id = runs[0].info.run_id
        else:
            metrics = json.loads(METRICS.read_text(encoding="utf-8"))
            with mlflow.start_run(run_name=f"olist-{version}-selected") as run:
                run_id = run.info.run_id
                mlflow.set_tag("source_fingerprint", digest)
                mlflow.log_param("selected_model", metrics["selected_model"])
                mlflow.log_param("threshold_f1", metrics["validation_threshold_f1"])
                for split in ("validation", "test"):
                    for key, value in metrics[split].items():
                        if isinstance(value, (int, float)):
                            mlflow.log_metric(f"{split}_{key}", float(value))
                        elif key == "confusion_matrix":
                            for cell, count in value.items():
                                mlflow.log_metric(f"{split}_{cell}", float(count))
                mlflow.log_artifact(str(METRICS))
                mlflow.spark.log_model(PipelineModel.load(str(MODEL)), artifact_path="model",
                                       pip_requirements=["pyspark==3.5.3", "numpy==1.26.4", "pandas==2.1.4"])
        versions = client.search_model_versions(f"name = '{NAME}'")
        existing = next((v for v in versions if v.run_id == run_id), None)
        version = existing or mlflow.register_model(f"runs:/{run_id}/model", NAME)
        print(f"Modèle enregistré : {NAME}, version {version.version}, run {run_id}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
