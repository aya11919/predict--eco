#!/bin/sh
while true; do
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 768m --conf spark.jars.ivy=/tmp/ivy-cache --packages io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.5 /opt/project/grafana/collect_metrics.py || echo 'Collecte Spark en échec'
  sleep 120
done