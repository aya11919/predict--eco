# Kafka vers Delta Bronze

Depuis PowerShell à la racine, avec Kafka et spark-streaming démarrés, lancer le traitement du flux disponible.

```powershell
docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec spark-streaming sh -c "mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy-cache --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/project/spark/streaming/kafka_to_bronze.py"
```

Pour lire et contrôler la table sans la modifier.

```powershell
docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec spark-streaming sh -c "mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy-cache --packages io.delta:delta-spark_2.12:3.2.0 /opt/project/spark/streaming/kafka_to_bronze.py --validate"
```

Le premier lancement lit les offsets disponibles depuis le début. Les lancements suivants reprennent le checkpoint. Ajouter `--continuous` pour attendre les événements suivants. Les coordonnées Kafka identifient les messages, tandis que plusieurs messages peuvent contenir le même order_id. Les règles de déduplication métier seront appliquées en Silver. La table contient les messages bruts, y compris les champs du replay. Restreindre son accès. Aucun chemin Bronze historique n'est remplacé.
## Dépendances des prédictions

Le service spark-streaming utilise une image Spark 3.5.3 contenant NumPy et Pandas. Depuis PowerShell à la racine, reconstruire après modification des dépendances.

`powershell
docker compose -f docker-compose.yml -f docker-compose.streaming.yml build spark-streaming
docker compose -f docker-compose.yml -f docker-compose.streaming.yml up -d --no-deps spark-streaming
docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec spark-streaming python3 -c "import numpy,pandas; print(numpy.__version__, pandas.__version__)"
``n