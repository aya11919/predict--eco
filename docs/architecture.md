# Architecture Olist

```mermaid
flowchart LR
  CSV[CSV Olist] --> P[Préparation Python]
  P --> B[Bronze batch]
  B --> S[Silver batch]
  S --> G[Gold v2 et split chronologique]
  G --> M[Spark MLlib]
  M --> T[MLflow]
  P --> K[Replay Kafka]
  K --> SB[Bronze streaming]
  SB --> SS[Silver streaming]
  SS --> V[Prédictions Gold v2]
  S --> R[Réconciliation]
  SS --> R
  S --> A[Gold analytique v1]
  V --> PG[PostgreSQL et métriques]
  A --> PG
  PG --> SU[Superset]
  PG --> GR[Grafana]
  AF[Airflow] --> P
  AF --> Q[Great Expectations]
  S --> Q
```

Le batch construit les données historiques et le modèle. Le flux reprend les événements Kafka depuis ses checkpoints. Les traitements streaming peuvent fonctionner en continu avec `--continuous`, ou traiter les événements disponibles puis terminer.

Airflow exécute le workflow batch et vérifie la cohérence des données du flux lorsqu'elles existent. La collecte Grafana est périodique. Superset utilise des vues PostgreSQL issues de Gold. La publication de son ancien tableau de bord de risque reste manuelle.

Les agrégats historiques et les prédictions ont des périmètres différents. La dimension `risque_test` de Gold analytique couvre uniquement le test chronologique. Les dimensions catégorie et paiement peuvent compter une commande dans plusieurs segments.

Schéma exporté en [SVG](architecture.svg).
