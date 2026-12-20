# Olist — Prédiction des annulations e-commerce

Projet Big Data avec Spark 3.5.3, Delta Lake 3.2.0, Kafka, Spark MLlib, PostgreSQL, Superset et Grafana. Les événements Kafka sont des commandes historiques Olist rejouées pour la démonstration.

## Architecture

1. Le CSV préparé alimente Bronze batch, puis Silver batch.
2. Gold v2 construit les features et les partitions chronologiques.
3. Spark MLlib entraîne les modèles et sauvegarde le pipeline v1.
4. Le replay Kafka alimente Bronze streaming, Silver streaming et les prédictions Delta.
5. PostgreSQL reçoit les agrégats pour Superset et les mesures pour Grafana.

## Prérequis

- Windows, PowerShell et Docker Desktop démarré en mode Linux.
- Python pour le producteur Kafka local et un environnement virtuel `.venv`.
- Une connexion Internet pour télécharger les images et les dépendances Maven lors du premier lancement.
- Les CSV Olist et les tables Delta existantes pour la démonstration complète.

Ouvrir PowerShell dans le dossier du projet, puis vérifier les outils.

```powershell
Set-Location 'C:\Users\dell\Desktop\predict--eco'
docker version
docker compose version
python --version
```

## Démarrer la démonstration existante

Le fichier local `.env.superset` fournit les mots de passe et la clé de Superset. Sur une nouvelle installation, créer ce fichier avec des valeurs privées pour `OLIST_DB_PASSWORD`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD` et `GRAFANA_ADMIN_PASSWORD`. Ne pas le publier dans Git.

Définir une fois les arguments Compose dans la session PowerShell.

```powershell
$composeArgs = @(
  '--env-file', '.env.superset',
  '--env-file', '.env.platform',
  '-f', 'docker-compose.yml',
  '-f', 'docker-compose.streaming.yml',
  '-f', 'docker-compose.superset.yml',
  '-f', 'docker-compose.grafana.yml',
  '-f', 'docker-compose.platform.yml'
)
docker compose @composeArgs up -d --build
docker compose @composeArgs ps
```

La construction de `spark-streaming` inclut NumPy et Pandas. Pour vérifier les versions dans le conteneur.

```powershell
docker compose @composeArgs exec -T spark-streaming python3 -c "import numpy,pandas; print(numpy.__version__, pandas.__version__)"
```

## Rejouer et traiter des commandes

Installer le client Kafka dans le virtualenv si nécessaire.

```powershell
if (-not (Test-Path .\.venv\Scripts\python.exe)) { python -m venv .venv }
.\.venv\Scripts\python.exe -m pip install -r ingestion/requirements-streaming.txt
docker compose @composeArgs exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ecommerce_orders --partitions 1 --replication-factor 1
.\.venv\Scripts\python.exe ingestion/kafka_replay_producer.py --input data/processed/ecommerce_orders.csv --limit 100 --delay 0.1
```

Cette commande rejoue les 100 premières lignes. Si ces identifiants existent déjà, Silver et les prédictions les dédupliquent. Bronze conserve les nouveaux offsets Kafka.

Exécuter les trois traitements dans cet ordre. Chaque commande traite les données disponibles puis termine. Les checkpoints sont conservés dans `data/checkpoints`.

```powershell
$delta = 'io.delta:delta-spark_2.12:3.2.0'
$kafkaPackages = "$delta,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1024m --conf spark.jars.ivy=/tmp/ivy-cache --packages $kafkaPackages /opt/project/spark/streaming/kafka_to_bronze.py
if ($LASTEXITCODE -ne 0) { throw 'Échec Bronze' }
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1024m --conf spark.jars.ivy=/tmp/ivy-cache --packages $delta /opt/project/spark/streaming/bronze_to_silver.py
if ($LASTEXITCODE -ne 0) { throw 'Échec Silver' }
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1024m --conf spark.jars.ivy=/tmp/ivy-cache --packages $delta /opt/project/spark/streaming/predict_silver.py
if ($LASTEXITCODE -ne 0) { throw 'Échec prédictions' }
```

Ajouter `--continuous` à un script pour attendre les nouveaux événements. Dans ce mode, lancer chaque traitement dans un terminal distinct. Ne pas lancer deux instances sur le même checkpoint.

## Vérifier les résultats

Contrôle en lecture seule des prédictions streaming.

```powershell
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1024m --conf spark.jars.ivy=/tmp/ivy-cache --packages $delta /opt/project/spark/streaming/predict_silver.py --validate
```

Le test reproductible de bout en bout utilise 100 commandes réelles absentes de Silver. Choisir un nouvel identifiant alphanumérique à chaque test.

```powershell
$run = 'demo20261219a'
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 768m --conf spark.jars.ivy=/tmp/ivy-cache --packages $delta /opt/project/tests/e2e_replay_check.py prepare $run
if ($LASTEXITCODE -ne 0) { throw 'Préparation du test échouée' }
.\.venv\Scripts\python.exe ingestion/kafka_replay_producer.py --input "data/e2e_runs/$run/input.csv" --limit 100 --delay 0.02
```

Exécuter ensuite les trois commandes de traitement ci-dessus, puis contrôler le replay.

```powershell
docker compose @composeArgs exec -T spark-streaming /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 768m --conf spark.jars.ivy=/tmp/ivy-cache --packages $delta /opt/project/tests/e2e_replay_check.py verify $run
```

Le contrôle attend 100 identifiants du test dans chaque couche et des probabilités et niveaux de risque valides. Les fichiers de test sont conservés sous `data/e2e_runs`.

## Tableaux de bord

- [Grafana](http://localhost:3001/d/olist-monitoring) affiche les volumes et délais de collecte. Le collecteur rafraîchit PostgreSQL périodiquement. Les compteurs correspondent aux données déjà ingérées en Bronze.
- [Superset](http://localhost:8088/superset/dashboard/olist-risques/) affiche les agrégats de risque. La publication est manuelle, voir `superset/README.md`.

Les comptes administrateurs et mots de passe sont locaux. Consulter `.env.superset` dans votre éditeur sans le partager. Pour une nouvelle installation Superset, suivre aussi l'initialisation décrite dans `superset/README.md`.

```powershell
docker compose @composeArgs logs --tail 40 metrics-collector
docker compose @composeArgs ps
```

## Données batch et entraînement

Le script prépare les quatre CSV Olist et calcule les agrégats articles et paiements séparément avant les jointures. Il refuse d'écraser un fichier existant. L'absence de lignes d'articles ou de paiements donne un compte et un montant nuls. Les valeurs invalides dans les lignes présentes bloquent le traitement.

Pour vérifier une reconstruction sans toucher au CSV courant, choisir un nouveau nom de sortie.

```powershell
.\.venv\Scripts\python.exe -m pip install pandas
.\.venv\Scripts\python.exe prepare_olist_dataset.py --data-dir 'C:\Users\dell\Downloads\archive (2)' --output data/processed/ecommerce_orders_rebuild.csv
```

Le CSV reconstruit contient les colonnes attendues par Silver et Gold. Le test sur les fichiers Olist locaux a produit 97 103 lignes et 11 colonnes, avec les mêmes identifiants et valeurs que le CSV existant, à la tolérance numérique près.
- Les scripts batch sont dans `spark/batch` et `spark/silver`. Ils écrasent leurs tables de destination. Ne pas les relancer sur les données existantes sans sauvegarde et décision explicite.
- Gold v2 écrit `v2_cancellation_features`, `v2_train_chronological` et `v2_test_chronological`. Le script refuse d'écraser une sortie existante.
- `ml/train.py` entraîne les modèles à partir de Gold v2. Le modèle v1 et les métriques sont dans `data/models/v1`. Voir `ml/README.md` pour les commandes et les limites.

L'hypothèse de prédiction est le checkout, après connaissance du panier et du paiement. La disponibilité exacte de ces agrégats à cet instant reste à confirmer en production. Les identifiants, la cible et la date brute ne sont pas des prédicteurs. Le score pondéré sert au classement et n'est pas une probabilité calibrée.

## Arrêter et reprendre

```powershell
docker compose @composeArgs stop
docker compose @composeArgs up -d
```

Les volumes et les fichiers Delta sont conservés. Éviter `down -v`, qui supprimerait les volumes PostgreSQL, Kafka et Grafana. Les tables Delta et checkpoints sont dans le dossier local `data`. Ne pas les supprimer séparément pour réinitialiser un flux.

## Organisation

| Dossier | Rôle |
|---|---|
| `spark/batch`, `spark/silver`, `spark/gold` | Préparation batch et features |
| `spark/streaming` | Ingestion, nettoyage et prédictions |
| `ingestion` | Producteur de replay Kafka |
| `ml` | Entraînement et évaluation |
| `superset`, `grafana` | Restitution et monitoring |
| `docker` | Image Spark streaming et dépendances Python |
| `tests` | Contrôles des prédictions et du replay |
| `data` | Données, modèles et checkpoints locaux |

## Limites

Olist couvre 2016–2018 et les annulations sont rares. La validation est chronologique, le seuil est choisi sur la validation et les métriques PR-AUC, rappel et F1 sont privilégiées. Un replay historique ne mesure pas la performance sur des commandes réelles actuelles.

## Plateforme complémentaire

L'extension platform ajoute Great Expectations, MLflow, Airflow et la collecte des offsets Kafka. Le fichier local .env.platform indique OLIST_RAW_DIR, le dossier des CSV originaux monté en lecture seule. Utiliser un chemin Windows avec des barres obliques, par exemple C:/Users/dell/Downloads/archive (2).

- Airflow ouvre http://localhost:8080. Le mot de passe initial se trouve dans /opt/airflow/standalone_admin_password.txt dans le conteneur airflow.
- MLflow ouvre http://localhost:5000. Le modèle enregistré est olist-cancellation.
- Le DAG olist_batch conserve les tables existantes et exécute les contrôles avant Gold. Le lancement se fait depuis l'interface Airflow.
- Le dashboard Superset supplémentaire est disponible à http://localhost:8088/superset/dashboard/olist-decision-v1/ après son initialisation.
- Grafana collecte les états applicatifs et le retard Kafka en offsets. L'état spark_checkpoint indique la présence d'un checkpoint, pas un processus Spark actif.

La validation et les rapports sont conservés sous data/quality_reports. La prédiction streaming v2 est horodatée dans gold/stream_predictions_v2. Les anciennes tables v1 restent intactes.

Pour envoyer des commandes sans cible connue, ajouter --omit-label au producteur Kafka. Le flux accepte les étiquettes absentes et refuse les étiquettes présentes mais invalides.

Les analyses Gold v1 sont un instantané. Les dimensions catégorie et paiement peuvent se recouper. La dimension risque_test couvre le test chronologique. Voir docs/data_dictionary.md.

Les guides complémentaires se trouvent dans docs/architecture.md, docs/gouvernance.md et docs/soutenance.md.
## Flux continu et démonstration complète

L’extension `docker-compose.continuous.yml` lance trois traitements Spark en continu sur les checkpoints existants. Arrêter ces services avant de lancer les commandes batch de replay ou de validation qui écrivent sur les mêmes checkpoints. La première exécution télécharge les dépendances Maven et peut prendre plusieurs minutes. Prévoir suffisamment de mémoire Docker.

```powershell
$continuousArgs = $composeArgs + @('-f', 'docker-compose.continuous.yml')
docker compose @continuousArgs up -d stream-bronze stream-silver stream-predict
docker compose @continuousArgs logs --tail 40 stream-bronze stream-silver stream-predict
# Pour arrêter uniquement les traitements continus
docker compose @continuousArgs stop stream-predict stream-silver stream-bronze
```

Le producteur peut envoyer des événements sans cible avec `--omit-label`. Les prédictions du flux utilisent le modèle v1. Le registre MLflow contient également les expériences v2, qui ne sont pas automatiquement promues dans le flux.

## Orchestration et registre

```powershell
docker compose @composeArgs exec -T airflow airflow dags unpause olist_batch
docker compose @composeArgs exec -T airflow airflow dags trigger olist_batch
docker compose @composeArgs exec -T airflow airflow dags list-runs -d olist_batch --output json
```

Le DAG est déclenché manuellement. Il conserve les sorties existantes et s’arrête si une sortie est partielle. Les tests de qualité produisent des rapports dans `data/quality_reports`. Le suivi des expériences est accessible sur [MLflow](http://localhost:5000) et le DAG sur [Airflow](http://localhost:8080).

## Restitution et livrables

Le [dashboard décisionnel](http://localhost:8088/superset/dashboard/olist-decision-v1/) exploite Gold et PostgreSQL. Sur une nouvelle installation, initialiser Superset selon `superset/README.md`, puis exécuter `docker compose @composeArgs exec -T superset python /app/olist/decision_dashboard.py` après publication Gold.

Le rapport de 16 pages, la présentation de 12 diapositives et le schéma sont dans `docs/Olist_rapport_technique.docx`, `docs/Olist_presentation.pptx` et `docs/architecture.svg`. La répartition proposée pour la soutenance se trouve dans `docs/soutenance.md`.

## Télémétrie Spark

Les flux continus publient un signal toutes les 15 secondes dans `data/stream_telemetry`. Le collecteur reporte l’activité et la durée du dernier micro-lot observé dans PostgreSQL. Un signal ancien de plus de 120 secondes est considéré indisponible. Les durées sont échantillonnées et peuvent ne pas couvrir tous les micro-lots. Le panneau Grafana « Durée des derniers micro-lots Spark » affiche ces valeurs lorsqu’un lot a été traité.

## Versionnement Git et GitHub

Les données, checkpoints, environnements et fichiers `.env` locaux sont exclus de Git. Les exemples `.env.*.example` décrivent les variables à renseigner. Vérifier les fichiers avant une publication.

```powershell
git status
git log --oneline -5
```

Pour relier le dépôt local à un dépôt GitHub créé par votre équipe, saisir son URL et vérifier le dépôt de destination avant l’envoi.

```powershell
$repoUrl = Read-Host 'URL du dépôt GitHub de votre équipe'
git remote add origin $repoUrl
git push -u origin main
```
