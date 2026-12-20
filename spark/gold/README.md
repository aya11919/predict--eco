# Gold v2 — Features et découpage chronologique

Le script lit la table Silver batch et construit le vecteur `features` à partir des agrégats du panier et du paiement, de l'État client et des variables calendaires. L'hypothèse est une prédiction au checkout, lorsque ces valeurs sont connues. Leur disponibilité doit être confirmée dans le système réel.

Les commandes sans article ou paiement positif sont exclues, ainsi que septembre et octobre 2018. L'encodage est ajusté sur le train. Les identifiants, la cible et la date brute ne sont pas dans le vecteur prédictif.

Les sorties `v2_cancellation_features`, `v2_train_chronological` et `v2_test_chronological` sont créées dans `data/lakehouse/gold`. Le script refuse d'écraser une sortie existante.

Pour les commandes de démarrage et les précautions de reconstruction, consulter [le README principal](../../README.md).
