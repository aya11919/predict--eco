# Entraînement ML Olist v1

Hypothèse: la décision est faite au checkout, une fois panier et paiement connus. Les commandes annulées avant tout article sont hors périmètre. Les modèles n'utilisent que le vecteur `features` déjà généré par Gold v2; `order_id`, `customer_id`, `customer_city`, `is_cancelled` et la date brute restent hors prédicteurs.

Gold lue (d'après `spark/gold/build_gold_features.py`):
- `data/lakehouse/gold/v2_train_chronological`
- `data/lakehouse/gold/v2_test_chronological`
- vecteur `features`, cible `is_cancelled`, date `order_purchase_timestamp`.

Le train est divisé chronologiquement: premiers ~80% fit, derniers ~20% validation. Le test n'intervient ni dans l'ajustement ni dans le seuil. Les poids inverses de classes sont calculés sur le fit seulement. Les modèles LR, RF, GBT reçoivent `weightCol=classWeight`; Spark 3.5.3 expose ce paramètre sur ces estimateurs. Si un modèle le rejette, le job échoue explicitement (pas de sous-échantillonnage silencieux).

Le seuil de décision maximise F1 sur validation. Risques: p>=P95 validation = élevé; P80<=p<P95 = moyen; sinon faible. Ces seuils servent à classer le risque, pas à retoucher le test.

Sorties neuves, avec refus d'écrasement: `data/models/v1/best_pipeline`, `data/models/v1/metrics.json`, `data/lakehouse/gold/v1_predictions`.

PowerShell, depuis la racine du projet:

```powershell
docker compose -f docker-compose.yml -f docker-compose.streaming.yml up -d --build spark-streaming
docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec spark-streaming sh -c "mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/ivy-cache /opt/project/ml/train.py"
docker compose -f docker-compose.yml -f docker-compose.streaming.yml exec spark-streaming sh -c "mkdir -p /tmp/ivy-cache && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/ivy-cache /opt/project/tests/verify_predictions.py"
```

Résultats attendus: Gold train 77,473 (374 positifs), test 19,465 (87 positifs); prédictions test 19,465, probas [0,1], catégories risque autorisées, aucun order_id répété. PR-AUC proche de 1 est suspecte et mérite audit de fuite; PR-AUC aléatoire de référence ≈ prévalence test. Le rappel/F1 bas peut arriver avec classe positive rare; accuracy n'est pas une métrique de sélection.

Limites: annulations très rares, hypothèse checkout à confirmer côté métier, données Olist historiques 2016-2018 et biais possibles de représentativité.