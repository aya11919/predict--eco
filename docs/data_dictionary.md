# Dictionnaire des données

| Table | Grain | Contenu |
|---|---|---|
| `bronze/ecommerce_orders` | commande batch | CSV préparé, source et horodatage d'ingestion |
| `silver/ecommerce_orders` | commande batch | Types normalisés, identifiants, montants et cible |
| `bronze/ecommerce_orders_kafka` | message Kafka | Payload, topic, partition, offset et horodatages |
| `silver/ecommerce_orders_kafka` | commande | Champs typés et dédupliqués par order_id |
| `gold/v2_train_chronological` et `v2_test_chronological` | commande éligible | Vecteur features, cible et date de référence |
| `gold/stream_predictions_v2` | commande éligible | Classe, score, risque et prediction_timestamp |
| `gold/decision_v1` | jour, dimension, segment | Commandes et annulations agrégées |

Les identifiants servent aux jointures et à la traçabilité. Ils n'entrent pas dans le vecteur prédictif. La cible vaut 1 pour canceled et 0 pour delivered dans le batch. Une commande non étiquetée peut entrer dans le flux.

Les montants et compteurs sont des informations de checkout supposées disponibles. La date brute et la cible sont exclues du vecteur. Le score pondéré demande une calibration avant interprétation probabiliste.

Le montant annulé global correspond au paiement. Par catégorie, il correspond au prix des articles et au fret de cette catégorie. Par mode de paiement, il correspond aux paiements de ce mode. Les segments peuvent se recouper.
