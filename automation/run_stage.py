"""Étapes idempotentes du workflow batch Olist, sans écrasement."""
import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path("/opt/project")
LAKE = ROOT / "data/lakehouse"
RAW = Path(os.environ.get("OLIST_DATA_DIR", ROOT / "data/raw"))
DELTA = "io.delta:delta-spark_2.12:3.2.0"
REQUIRED = ["olist_orders_dataset.csv", "olist_customers_dataset.csv",
            "olist_order_items_dataset.csv", "olist_order_payments_dataset.csv"]


def run(command):
    print("Exécution :", " ".join(map(str, command)), flush=True)
    subprocess.run(list(map(str, command)), cwd=ROOT, check=True)


def spark(script, *args):
    run(["spark-submit", "--master", "local[2]", "--driver-memory", "1024m",
         "--conf", "spark.jars.ivy=/tmp/olist-ivy", "--packages", DELTA + (",org.postgresql:postgresql:42.7.5" if script == "spark/gold/publish_decision.py" else ""),
         ROOT / script, *args])


def delta_exists(path):
    if (path / "_delta_log").is_dir():
        return True
    if path.exists():
        raise RuntimeError(f"Chemin incomplet ou non Delta : {path}")
    return False


def ensure_delta(path, script):
    if delta_exists(path):
        print(f"Table existante conservée : {path}")
    else:
        spark(script)
        if not delta_exists(path):
            raise RuntimeError(f"Sortie absente : {path}")


def execute(stage):
    if stage == "sources":
        missing = [name for name in REQUIRED if not (RAW / name).is_file()]
        if missing:
            raise FileNotFoundError(f"Sources absentes dans {RAW} : {missing}")
        print(f"Sources Olist présentes : {RAW}")
    elif stage == "prepare":
        import pandas as pd
        path = ROOT / "data/processed/ecommerce_orders.csv"
        required = {"order_id", "customer_id", "order_purchase_timestamp", "is_cancelled",
                    "item_count", "items_amount", "freight_amount", "payment_amount",
                    "payment_count", "customer_city", "customer_state"}
        if not path.exists():
            run([sys.executable, ROOT / "prepare_olist_dataset.py", "--data-dir", RAW])
        header = set(pd.read_csv(path, nrows=0).columns)
        if not required.issubset(header):
            raise ValueError(f"Colonnes absentes : {sorted(required - header)}")
        print("CSV préparé conservé et schéma vérifié")
    elif stage == "bronze":
        ensure_delta(LAKE / "bronze/ecommerce_orders", "spark/batch/load_bronze.py")
    elif stage == "silver":
        ensure_delta(LAKE / "silver/ecommerce_orders", "spark/silver/bronze_to_silver.py")
    elif stage == "quality":
        spark("quality/validate_silver.py", "--label", "batch_silver")
        if delta_exists(LAKE / "silver/ecommerce_orders_kafka"):
            spark("quality/validate_silver.py", "--path", LAKE / "silver/ecommerce_orders_kafka",
                  "--label", "stream_silver", "--allow-unlabelled")
    elif stage == "gold":
        paths = [LAKE / ("gold/v2_" + n) for n in
                 ("cancellation_features", "train_chronological", "test_chronological")]
        present = [delta_exists(p) for p in paths]
        if all(present):
            print("Gold v2 existante conservée")
        elif any(present):
            raise RuntimeError("Gold v2 partielle : intervention requise")
        else:
            spark("spark/gold/build_gold_features.py")
    elif stage == "train":
        model = ROOT / "data/models/v1/best_pipeline"
        metrics = ROOT / "data/models/v1/metrics.json"
        predictions = LAKE / "gold/v1_predictions"
        present = [model.is_dir(), metrics.is_file(), delta_exists(predictions)]
        if all(present):
            print("Modèle v1 existant conservé")
        elif any(present) or model.parent.exists():
            raise RuntimeError("Sorties v1 partielles : intervention requise")
        else:
            run(["spark-submit", "--master", "local[2]", "--driver-memory", "1024m",
                 "--conf", "spark.jars.ivy=/tmp/olist-ivy", "--packages", DELTA, ROOT / "ml/train.py"])
    elif stage == "experiments":
        model = ROOT / "data/models/v2/best_pipeline"
        metrics = ROOT / "data/models/v2/metrics.json"
        predictions = LAKE / "gold/v2_predictions"
        present = [model.is_dir(), metrics.is_file(), delta_exists(predictions)]
        if all(present):
            print("Expériences v2 existantes conservées")
        elif any(present) or model.parent.exists():
            raise RuntimeError("Sorties v2 partielles : intervention requise")
        else:
            spark("ml/train_v2.py")
    elif stage == "register":
        spark("ml/register_model.py", "--version", "v2")
    elif stage == "analytics":
        spark("spark/gold/build_decision.py")
    elif stage == "publish":
        spark("spark/gold/publish_decision.py")
    elif stage == "reconcile":
        if delta_exists(LAKE / "silver/ecommerce_orders_kafka"):
            spark("spark/gold/reconcile.py")
        else:
            print("Réconciliation différée : Silver Kafka absente")
    else:
        raise ValueError(stage)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["sources", "prepare", "bronze", "silver", "quality",
                                         "gold", "train", "experiments", "register", "analytics", "publish", "reconcile"])
    execute(parser.parse_args().stage)
