"""Orchestration manuelle et relançable du traitement batch Olist."""
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

STAGES = ["sources", "prepare", "bronze", "silver", "quality", "gold",
          "train", "experiments", "register", "analytics", "publish", "reconcile"]

with DAG(
    dag_id="olist_batch",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["olist", "lakehouse"],
) as dag:
    tasks = [
        BashOperator(task_id=stage, bash_command=f"python /opt/project/automation/run_stage.py {stage}")
        for stage in STAGES
    ]
    for previous, following in zip(tasks, tasks[1:]):
        previous >> following
