# Attention

Ce script batch écrase la table Bronze existante. Consulter le README principal avant toute reconstruction.

# Chargement Batch Bronze Olist

Le service démarre Apache Spark 3.5.3 en mode local dans Docker. Le script lit `data/processed/ecommerce_orders.csv`, ajoute les champs de provenance `ingestion_timestamp` et `source_system`, puis écrit une table Delta dans `data/lakehouse/bronze/ecommerce_orders`.

La dépendance Delta est récupérée au lancement par `spark-submit` (Delta Lake 3.2.0 est compatible avec Spark 3.5.x et Scala 2.12). Le CSV source reste intact.

Dans PowerShell, depuis la racine du projet :

```powershell
docker compose up -d
docker compose exec spark /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0 /opt/project/spark/batch/load_bronze.py
docker compose down
```

Les données Bronze sont persistées dans `data/lakehouse/bronze/ecommerce_orders` sur l'hôte.