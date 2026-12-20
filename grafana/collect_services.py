"""Collecte des offsets Kafka et de l'état des composants applicatifs."""
import os
import time
import urllib.request
from pathlib import Path

import psycopg2
from kafka import KafkaConsumer

CHECKPOINT = Path("/checkpoints/ecommerce_orders_kafka_bronze")


def committed_offsets():
    commits = [int(p.name) for p in (CHECKPOINT / "commits").glob("*") if p.name.isdigit()]
    if not commits:
        return {}
    lines = (CHECKPOINT / "offsets" / str(max(commits))).read_text(encoding="utf-8").splitlines()
    if len(lines) < 3:
        return {}
    import json
    return json.loads(lines[2]).get("ecommerce_orders", {})


def http_state(url):
    try:
        with urllib.request.urlopen(url, timeout=8) as response:
            return response.status == 200
    except Exception:
        return False


def collect():
    import json
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    states = [("airflow", http_state("http://airflow:8080/health")),
              ("mlflow", http_state("http://mlflow:5000/health"))]
    lags = []
    consumer = None
    try:
        consumer = KafkaConsumer(bootstrap_servers="kafka:9092", request_timeout_ms=15000,
                                 enable_auto_commit=False)
        partitions = consumer.partitions_for_topic("ecommerce_orders")
        states.append(("kafka", bool(partitions)))
        if partitions:
            from kafka import TopicPartition
            tps = [TopicPartition("ecommerce_orders", p) for p in sorted(partitions)]
            ends = consumer.end_offsets(tps)
            offsets = committed_offsets()
            for tp in tps:
                if str(tp.partition) in offsets:
                    committed = int(offsets[str(tp.partition)])
                    lags.append((now, tp.partition, committed, ends[tp], max(0, ends[tp] - committed)))
    except Exception as exc:
        print("Collecte Kafka indisponible :", type(exc).__name__, flush=True)
        states.append(("kafka", False))
    finally:
        if consumer is not None:
            consumer.close()
    # Les signaux sont rafraîchis par les processus Spark toutes les 15 secondes.
    telemetry = []
    from datetime import timedelta
    for stage in ("bronze", "silver", "prediction"):
        try:
            record = json.loads((Path("/telemetry") / (stage + ".json")).read_text(encoding="utf-8"))
            observed = datetime.fromisoformat(record["observed_at"])
            active = bool(record["active"]) and timedelta(0) <= now - observed < timedelta(seconds=120)
            states.append(("spark_" + stage, active))
            telemetry.append((now, stage, active, record.get("query_id"), record.get("batch_id"),
                              record.get("input_rows"), record.get("duration_ms")))
        except (OSError, ValueError, KeyError):
            states.append(("spark_" + stage, False))
    # Le checkpoint indique une exécution passée, pas un processus Spark vivant.
    states.append(("spark_checkpoint", bool(committed_offsets())))
    conn = psycopg2.connect(host="olist-postgres", dbname="olist_analytics", user="olist",
                            password=os.environ["OLIST_DB_PASSWORD"])
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""CREATE TABLE IF NOT EXISTS olist_service_metrics
                  (collected_at timestamptz, service text, up boolean)""")
                cur.execute("""CREATE TABLE IF NOT EXISTS olist_kafka_lag
                  (collected_at timestamptz, partition_id integer, committed_offset bigint,
                   end_offset bigint, lag bigint)""")
                cur.executemany("INSERT INTO olist_service_metrics VALUES (%s,%s,%s)",
                                [(now, name, up) for name, up in states])
                cur.execute("""CREATE TABLE IF NOT EXISTS olist_stream_runtime
                  (collected_at timestamptz, stage text, active boolean, query_id text,
                   batch_id bigint, input_rows bigint, duration_ms bigint)""")
                if telemetry:
                    cur.executemany("INSERT INTO olist_stream_runtime VALUES (%s,%s,%s,%s,%s,%s,%s)", telemetry)
                if lags:
                    cur.executemany("INSERT INTO olist_kafka_lag VALUES (%s,%s,%s,%s,%s)", lags)
        print(f"Mesures publiées : {len(states)} états, {len(lags)} partitions", flush=True)
    finally:
        conn.close()


if __name__ == "__main__":
    while True:
        try:
            collect()
        except Exception as exc:
            print("Collecte en échec :", type(exc).__name__, flush=True)
        time.sleep(120)
