# 🛒 Olist — Prédiction des annulations e-commerce

Projet Big Data permettant d'analyser les commandes e-commerce et de prédire leur risque d'annulation.

## 📌 Présentation

Ce projet utilise le dataset historique Olist et une architecture Big Data combinant traitement batch, streaming, stockage Delta Lake et Machine Learning.

## 🏗️ Architecture

```mermaid
flowchart TD
    A[Dataset Olist CSV] --> B[Préparation Python]
    B --> C[Bronze Delta]
    C --> D[Silver Delta]
    D --> E[Gold Delta]
    E --> F[Spark MLlib]
    F --> G[MLflow]
    B --> H[Kafka Replay]
    H --> I[Bronze Streaming]
    I --> J[Silver Streaming]
    J --> K[Prédictions]
    E --> L[PostgreSQL]
    K --> M[Monitoring]
    L --> N[Superset]
    M --> O[Grafana]
    P[Airflow] --> B
```

## 🛠️ Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Préparation des données |
| Apache Spark 3.5.3 | Traitement distribué |
| Delta Lake 3.2.0 | Stockage des tables |
| Apache Kafka | Ingestion des événements |
| Spark MLlib | Classification |
| Great Expectations | Qualité des données |
| Airflow | Orchestration |
| MLflow | Suivi des expériences |
| PostgreSQL | Données analytiques |
| Superset | Analyse décisionnelle |
| Grafana | Monitoring |
| Docker Compose | Déploiement local |

## 📊 Dataset

Source : [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

Les données couvrent la période 2016–2018.

### Volumes

| Indicateur | Nombre |
|---|---:|
| Commandes préparées | 97 103 |
| Commandes annulées | 625 |
| Commandes livrées | 96 478 |
| Train ML | 77 473 |
| Test ML | 19 465 |
| Annulations dans le test | 87 |

## 🥉🥈🥇 Lakehouse

### Bronze
- Ingestion des données.
- Conservation de la source.
- Horodatage de l'ingestion.
- Stockage Delta Lake.

### Silver
- Nettoyage des données.
- Vérification des types.
- Contrôle des valeurs manquantes.
- Déduplication.
- Validation avec Great Expectations.

### Gold
- Création des features.
- Préparation des données analytiques.
- Split chronologique.
- Stockage des prédictions.
- Réconciliation batch et streaming.

## 🤖 Machine Learning

Trois modèles sont utilisés avec Spark MLlib.

- Logistic Regression
- Random Forest
- Gradient Boosted Trees

### Métriques

- PR-AUC
- ROC-AUC
- Precision
- Recall
- F1-score
- Matrice de confusion

Les classes sont pondérées pour tenir compte de la rareté des annulations.

Le modèle v1 a obtenu une PR-AUC d'environ 0,015 sur le test chronologique. Le taux de base des annulations est d'environ 0,45 %.

Le score sert au classement des commandes selon leur risque.

## ⚡ Streaming

Kafka reçoit les commandes Olist rejouées sous forme d'événements JSON.

Le pipeline comprend les étapes suivantes.

1. Production des événements Kafka.
2. Ingestion Spark Structured Streaming.
3. Stockage Bronze.
4. Nettoyage Silver.
5. Prédiction du risque.
6. Stockage des prédictions dans Delta Lake.
7. Monitoring avec Grafana.

### Résultat du test de bout en bout

Le dernier test a traité 100 commandes Olist.

| Contrôle | Résultat |
|---|---|
| Bronze | 100 commandes |
| Silver | 100 commandes |
| Prédictions | 100 |
| Prédictions invalides | 0 |
| Validation E2E | PASS |
| Kafka lag après traitement | 0 |

## ✅ Qualité des données

Les contrôles Great Expectations vérifient notamment

- Unicité de `order_id`.
- Identifiants obligatoires.
- Types des colonnes.
- Valeurs de `is_cancelled`.
- Dates valides.
- Montants numériques.
- Valeurs manquantes.

Derniers résultats vérifiés

| Couche | Résultat |
|---|---|
| Silver batch | 19/19 |
| Silver streaming | 18/18 |
| Réconciliation | 0 différence |
| Doublons Gold | 0 |

## 📈 Plateforme décisionnelle

### Apache Superset

[Ouvrir Superset](http://localhost:8088/superset/dashboard/olist-decision-v1/)

Visualisations disponibles

- Total des commandes.
- Nombre d'annulations.
- Taux d'annulation.
- Évolution mensuelle.
- Analyse par catégorie.
- Analyse par paiement.
- Analyse par état.
- Répartition des niveaux de risque.

### Grafana

[Ouvrir Grafana](http://localhost:3001/d/olist-monitoring)

Monitoring des événements Kafka, des prédictions, des rejets et de la latence.

### Airflow

[Ouvrir Airflow](http://localhost:8080)

Le DAG `olist_batch` organise les étapes de traitement.

### MLflow

[Ouvrir MLflow](http://localhost:5000)

Suivi des expériences, paramètres, métriques et modèles.

## 📁 Structure du projet

```text
predict--eco/
├── airflow/
│   └── dags/
├── automation/
├── data/
├── docker/
├── docs/
├── grafana/
├── ingestion/
├── ml/
├── quality/
├── spark/
│   ├── batch/
│   ├── silver/
│   ├── gold/
│   └── streaming/
├── superset/
├── tests/
├── prepare_olist_dataset.py
├── docker-compose.yml
├── docker-compose.streaming.yml
├── docker-compose.continuous.yml
├── docker-compose.platform.yml
├── docker-compose.superset.yml
├── docker-compose.grafana.yml
└── README.md
```

## 🚀 Installation

### Prérequis

- Docker Desktop
- Docker Compose
- Git
- Python
- Dataset Olist

### Cloner le dépôt

```bash
git clone URL_DU_DEPOT
cd predict--eco
```

### Configuration

Créer les fichiers locaux à partir des exemples.

```powershell
Copy-Item .env.platform.example .env.platform
Copy-Item .env.superset.example .env.superset
```

Renseigner les variables locales demandées et le chemin des CSV Olist dans `.env.platform`.

### Démarrer les services

Depuis PowerShell, à la racine du projet.

```powershell
$composeArgs = @(
  '--env-file', '.env.superset',
  '--env-file', '.env.platform',
  '-f', 'docker-compose.yml',
  '-f', 'docker-compose.streaming.yml',
  '-f', 'docker-compose.continuous.yml',
  '-f', 'docker-compose.platform.yml',
  '-f', 'docker-compose.superset.yml',
  '-f', 'docker-compose.grafana.yml'
)

docker compose @composeArgs up -d --build
docker compose @composeArgs ps
```

### Lancer le pipeline batch

Ouvrir Airflow et lancer le DAG `olist_batch`.

### Vérifier les services

```powershell
docker compose @composeArgs ps
```

### Consulter les logs streaming

```powershell
docker compose @composeArgs logs --tail 50 stream-bronze stream-silver stream-predict
```

## 🔄 Arrêt du projet

```powershell
docker compose @composeArgs stop
```

Les données persistantes restent disponibles.

## 📚 Documentation

- [Architecture](docs/architecture.md)
- [Dictionnaire des données](docs/data_dictionary.md)
- [Gouvernance](docs/gouvernance.md)
- [Guide de soutenance](docs/soutenance.md)
- [Guide Machine Learning](ml/README.md)

## ⚠️ Limites

- Les événements Kafka proviennent du replay de données historiques.
- Les annulations sont rares.
- Les scores de risque ne sont pas des probabilités calibrées.
- Le modèle exclut les commandes sans article.
- L'environnement est destiné à une démonstration académique.

## 🎯 Objectifs pédagogiques

- Construire une architecture Big Data.
- Traiter des données batch et streaming.
- Mettre en place un Lakehouse.
- Entraîner des modèles distribués.
- Automatiser les traitements.
- Créer une plateforme décisionnelle.
- Superviser le fonctionnement du pipeline.

## 👥 Équipe

Projet réalisé dans le cadre d'un projet académique Big Data.

## 📄 Licence

À définir par l'équipe du projet.
