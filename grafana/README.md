# Monitoring Grafana Olist

Grafana affiche les mesures calculées depuis les tables Delta du flux. Un collecteur Spark publie un instantané dans PostgreSQL puis attend 120 secondes avant la collecte suivante. Le temps de collecte s’ajoute à cet intervalle. Les graphiques utilisent l’heure Kafka en UTC.

## Démarrage

Depuis PowerShell à la racine.

```powershell
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml -f docker-compose.grafana.yml up -d olist-postgres grafana metrics-collector
Start-Process 'http://localhost:3001/d/olist-monitoring'
```

Utilisateur `admin`. Le mot de passe local se trouve dans `.env.superset`.

```powershell
Get-Content .env.superset | Select-String '^GRAFANA_ADMIN_PASSWORD='
```

## Contrôles

```powershell
docker compose --env-file .env.superset -f docker-compose.yml -f docker-compose.superset.yml -f docker-compose.grafana.yml logs --tail 40 metrics-collector
```

Les événements comptés correspondent aux messages déjà écrits en Bronze. Le délai mesure la différence entre l’horodatage Kafka et l’ingestion Bronze, pas le retard du consommateur par rapport aux offsets du broker. Les rejets viennent de la quarantaine Silver. Le tableau des collectes indique le statut et la durée du collecteur Spark. Il ne mesure pas l’état de tous les services Docker. Les erreurs de traitement hors quarantaine et les arrêts du collecteur doivent aussi être examinés dans les journaux Docker.