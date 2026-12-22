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

Créer le topic puis utiliser de préférence le producteur Python dans Docker sur le broker interne `kafka:9092`. Le producteur Windows sur `localhost:9094` reste possible si le port publié est joignable.

```powershell
if (-not (Test-Path .\.venv\Scripts\python.exe)) { python -m venv .venv }
.\.venv\Scripts\python.exe -m pip install -r ingestion/requirements-streaming.txt
docker compose @composeArgs exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ecommerce_orders --partitions 1 --replication-factor 1
docker compose @composeArgs exec -T spark-streaming python3 /opt/project/ingestion/kafka_replay_producer.py --bootstrap kafka:9092 --input /opt/project/data/processed/ecommerce_orders.csv --limit 100 --delay 0.1
```

Pour l’exécuter depuis Windows, remplacer la commande Docker par `\.venv\Scripts\python.exe ingestion/kafka_replay_producer.py --input data/processed/ecommerce_orders.csv --limit 100 --delay 0.1` après installation de `ingestion/requirements-streaming.txt` dans `.venv`.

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

Dernière exécution vérifiée le 21 décembre 2026 : `closeout20261221a` a envoyé 100 commandes Olist réelles. Les tables Bronze, Silver streaming et prédictions sont passées chacune de 501 à 601 lignes; les 100 IDs du replay sont uniques dans chaque table et les prédictions invalides sont au nombre de 0 (`Validation End-to-End : PASS`). La réconciliation relancée après ce replay a conservé le snapshot Gold existant : Silver batch 97 103 lignes, Silver streaming 601, nouvelles commandes absentes du batch 0, snapshot Gold 97 103, différences 0 et doublons 0. Rapport : `data/quality_reports/reconciliation_48a3b084baa6413785965422aed3a40a.json`.

Après le replay, Great Expectations a validé Silver batch (19/19 règles; `data/quality_reports/batch_silver_a2a9e5d0b44241aa895b46186b30a221.json`) et Silver streaming (18/18; `data/quality_reports/stream_silver_8658688d725a49328de51dd760979f82.json`); aucune erreur de type. Le DAG `olist_batch` est chargé dans Airflow sans erreur d'import. Pendant la vérification, les endpoints de santé Superset, Grafana, MLflow et Airflow ont chacun répondu HTTP 200.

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
$rawDirLine = Get-Content .env.platform | Where-Object { $_ -match '^OLIST_RAW_DIR=' } | Select-Object -First 1
if (-not $rawDirLine) { throw 'OLIST_RAW_DIR absent de .env.platform' }
$rawDir = ($rawDirLine -split '=', 2)[1].Trim().Trim('"')
.\.venv\Scripts\python.exe prepare_olist_dataset.py --data-dir $rawDir --output data/processed/ecommerce_orders_rebuild.csv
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

L'extension platform ajoute Great Expectations, MLflow, Airflow et la collecte des offsets Kafka. Le fichier local `.env.platform` indique `OLIST_RAW_DIR`, le dossier des CSV originaux monté en lecture seule. Garder ce chemin local à votre machine et ne pas publier le fichier `.env.platform`.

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

Le DAG est déclenché manuellement. Il conserve les sorties existantes et s’arrête si une sortie est partielle. La réconciliation compare les Silver batch/stream puis construit une seule fois le snapshot Delta `data/lakehouse/gold/reconciled_stream_v1/orders`, sans écraser une version existante. Les tests de qualité produisent des rapports dans `data/quality_reports`. Le suivi des expériences est accessible sur [MLflow](http://localhost:5000) et le DAG sur [Airflow](http://localhost:8080).

Avant une première création de Silver batch, la tâche Airflow `silver` valide Bronze avec Great Expectations (`batch_pre_silver`). La tâche `quality` valide ensuite la Silver stockée. Le script batch direct utilise `errorifexists` et refuse donc d’écraser Silver; le DAG conserve la table existante.

## Restitution et livrables

Le [dashboard décisionnel](http://localhost:8088/superset/dashboard/olist-decision-v1/) exploite Gold et PostgreSQL. Sur une nouvelle installation, initialiser Superset selon `superset/README.md`, puis exécuter `docker compose @composeArgs exec -T superset python /app/olist/decision_dashboard.py` après publication Gold.

Le rapport de 16 pages, la présentation de 12 diapositives et le schéma sont dans `docs/Olist_rapport_technique.docx`, `docs/Olist_presentation.pptx` et `docs/architecture.svg`. La répartition proposée pour la soutenance se trouve dans `docs/soutenance.md`.

## Télémétrie Spark

Les flux continus publient un signal toutes les 15 secondes dans `data/stream_telemetry`. Le collecteur reporte l’activité et la durée du dernier micro-lot observé dans PostgreSQL. Un signal ancien de plus de 120 secondes est considéré indisponible. Les durées sont échantillonnées et peuvent ne pas couvrir tous les micro-lots. Le panneau Grafana « Durée des derniers micro-lots Spark » affiche ces valeurs lorsqu’un lot a été traité.

## Dashboard décisionnel v2 : périmètre et relance

Le dashboard « Olist | Analyse décisionnelle v1 » affiche deux périmètres explicitement séparés. Les KPI globaux couvrent 97 103 commandes et 625 annulations. Les KPI et graphiques de risque sont calculés sur le jeu de test chronologique v1, soit 19 465 commandes et 87 annulations. Le KPI « Risque élevé » compte 1 054 commandes de ce test, classées par quantiles de score calculés sur la validation.

Le modèle est limité aux commandes avec au moins un article. Les **164 commandes annulées sans article** sont hors périmètre d’entraînement et de prédiction : item_count=0 signalait directement l’annulation. Elles restent visibles dans les KPI globaux. Les agrégats d’articles et de paiement sont supposés disponibles au checkout.

Le score est un score de classement non calibré. Sur le test, la PR-AUC v1 vaut environ 0,015 face à un taux de base d’environ 0,45 %. Le groupe des 5 % de scores les plus élevés contient 14 des 87 annulations. Le taux observé augmente du groupe faible au groupe élevé, mais le risque élevé reste à environ 1,33 % d’annulations.

Pour éviter le double comptage dans les dimensions du nouveau dashboard, chaque commande reçoit un seul paiement principal (type du paiement de montant maximal ; égalité départagée par `payment_sequential`) et une seule catégorie principale (catégorie de l’article dont `price + freight_value` est maximal ; égalité départagée par `product_id`). Les commandes sans article ont la catégorie « inconnue » et sont exclues des graphiques de catégorie. Les articles originaux ne sont pas modifiés.

Les sorties dashboard sont versionnées dans `data/lakehouse/gold/dashboard_v2/orders` et `public.olist_dashboard_orders_v2`. Les vues PostgreSQL sont `olist_gold_daily_v2`, `olist_gold_monthly_v2`, `olist_gold_by_category_v2`, `olist_gold_by_payment_primary_v2`, `olist_gold_by_state_v2`, `olist_gold_risk_test_v2` et `olist_gold_high_risk_orders_v2`. Le script refuse d’écraser la table Delta ou la table de base PostgreSQL si elles existent ; il vérifie la Delta existante et recrée les vues avec `CREATE OR REPLACE VIEW`.

Le cache des requêtes de graphiques est configuré à 300 secondes dans `superset/superset_config.py` (cache mémoire local au processus Superset). Gunicorn garde un timeout de 180 secondes via `superset/start.sh`. Le cache ne remplace pas une agrégation Gold efficace ; les vues sont pré-agrégées pour que les charts ne recalculent pas Silver.

Depuis PowerShell, dans la racine du projet, reconstruire les vues Gold et actualiser le dashboard :

```powershell
$composeArgs = @(
  '--env-file', '.env.superset', '--env-file', '.env.platform',
  '-f', 'docker-compose.yml', '-f', 'docker-compose.streaming.yml',
  '-f', 'docker-compose.superset.yml', '-f', 'docker-compose.grafana.yml',
  '-f', 'docker-compose.platform.yml'
)
docker compose @composeArgs up -d spark olist-postgres superset
$packages = 'io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.3'
docker compose @composeArgs exec -T spark /opt/spark/bin/spark-submit `
  --master 'local[2]' --driver-memory 1g --conf spark.jars.ivy=/tmp/ivy-cache `
  --packages $packages /opt/project/spark/gold/build_dashboard_gold.py
docker compose @composeArgs restart superset
docker compose @composeArgs exec -T superset python /app/olist/decision_dashboard.py
```

Les vues PostgreSQL et les charts sont mis à jour de manière idempotente. Le dashboard expose notamment une série mensuelle, les catégories principales les plus annulées, les taux par catégorie avec un minimum de 100 commandes, les annulations par état du client et la table des commandes à risque élevé du test.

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

## Ablation des features calendaires (expérience v1)

Une expérience GBT versionnée retire `purchase_epoch_days`, `purchase_day_of_month` et `purchase_month` du vecteur. Elle conserve les 37 autres features, le split chronologique Gold v2 (77 473 train, 19 465 test), la pondération calculée sur le fit uniquement, `seed=42` et 500 réplications bootstrap stratifiées. Le test reste utilisé uniquement pour l’évaluation finale. Les sorties, sans écrasement, sont sous `data/models/feature_ablation_v1_corrected/`; le modèle de référence v1 et Gold v1/v2 ne sont pas modifiés.

L’exécution du 20 décembre 2026 a créé le run MLflow `b51f9edb44274f7d8fabafa7a94890f5` (`olist-feature-ablation-v1`), entrées Delta train/test version 0, hash du code exécuté `db19661322499dd9cb90ed8e8ac9441662e49ce64c0766c6b73cb381cdf0ae5d`. Le run contient les paramètres, métriques et importances. Rapport détaillé : `data/models/feature_ablation_v1_corrected/metrics.json`; importances : `feature_importance.json`.

| Modèle | PR-AUC | ROC-AUC | Rappel du top 5 % |
|---|---:|---:|---:|
| v1 existant | 0,01496 | 0,64636 | 0,1440 (environ 13/87) |
| Ablation des dates | 0,00940 | 0,67494 | 0,1312 (environ 11/87) |

IC 95 % bootstrap stratifiés (500 réplications, avec remise) : v1 PR-AUC [0,00659; 0,04779], ROC-AUC [0,58199; 0,70633], rappel top 5 % [0,07446; 0,21302]. Ablation : PR-AUC [0,00704; 0,01380], ROC-AUC [0,60402; 0,73480], rappel top 5 % [0,06897; 0,20690]. Les intervalles se chevauchent largement; avec 87 positives, le classement PR et le rappel au top 5 % restent incertains. En valeur ponctuelle, retirer ces trois dates baisse la PR-AUC et le rappel au top 5 %, mais augmente la ROC-AUC. Ce résultat ne justifie pas à lui seul un modèle enrichi.

Le run historique v1 avait 61 913 lignes de fit et v2 61 925, soit 12 de différence. Les artefacts historiques ne conservent ni cutoff ni liste d’identifiants affectés à chaque partition interne; la cause exacte ne peut donc pas être établie. La reproduction actuelle donne 61 925 lignes de fit avec cutoff `purchase_epoch_days=17609.697546296295` et 15 548 lignes de validation. Le test compte toujours 19 465 lignes.

Pour une première exécution sur une copie de travail sans la sortie versionnée déjà créée :

```powershell
docker compose @composeArgs up -d spark-streaming mlflow
docker compose @composeArgs exec -T spark-streaming sh -c 'mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 1g --conf spark.jars.ivy=/tmp/ivy-cache --packages io.delta:delta-spark_2.12:3.2.0 /opt/project/ml/feature_ablation_v1.py'
```

Le script s’arrête clairement si le dossier de sortie existe. Pour répéter cette expérience dans un nouveau répertoire, modifier explicitement `OUTPUT` vers une nouvelle version avant de relancer; ne pas supprimer une sortie précédente.
Un premier essai conservé dans `data/models/feature_ablation_v1/` a été marqué `FAILED` dans MLflow : son intervalle ROC bootstrap inversait le sens du classement. Ne pas utiliser ses métriques; le dossier `feature_ablation_v1_corrected` et le run `b51f9edb44274f7d8fabafa7a94890f5` sont les résultats corrigés.
#
 
 
