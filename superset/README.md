# Dashboard Superset Olist

Le dashboard affiche les agrégats de `stream_predictions_v1` par date d'achat et niveau de risque. Spark publie un instantané dans `olist_risk_daily` sur PostgreSQL. Les identifiants clients et commandes ne sont pas exportés. Le rafraîchissement de cet instantané est manuel.

## Ouvrir le dashboard

Depuis PowerShell à la racine du projet.

```powershell
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml up -d olist-postgres superset
Start-Process 'http://localhost:8088/superset/dashboard/olist-risques/'
```

Utilisateur `admin`. Le mot de passe local se trouve dans `.env.superset`. Pour l'afficher dans votre terminal personnel.

```powershell
Get-Content .env.superset | Select-String '^SUPERSET_ADMIN_PASSWORD='
```

## Republier les prédictions

Démarrer Spark si nécessaire avec `docker compose -f docker-compose.yml up -d spark`. La commande suivante remplace uniquement la table de restitution PostgreSQL `olist_risk_daily` par les agrégats courants de Delta.

```powershell
$line = Get-Content .env.superset | Where-Object { $_ -like 'OLIST_DB_PASSWORD=*' }
$dbpass = $line.Substring('OLIST_DB_PASSWORD='.Length)
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml exec -T -e "OLIST_DB_PASSWORD=$dbpass" spark sh -c "mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy-cache --packages io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.5 /opt/project/superset/publish_gold.py"
```

## Initialiser les graphiques sur une nouvelle installation

```powershell
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml exec -T superset python /app/olist/bootstrap.py
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml exec -T superset python /app/olist/configure_queries.py
```

Le score moyen est un score du modèle pondéré lors de son entraînement. Il sert au classement des risques et ne doit pas être interprété comme une fréquence d'annulation calibrée.