# Replay Kafka

Le producteur rejoue les lignes du CSV préparé vers le topic `ecommerce_orders` sur le port local 9094. Les événements sont historiques. Spark les traite ensuite en Bronze, Silver puis en prédictions Delta.

Les commandes PowerShell complètes, la préparation du virtualenv et le test End-to-End figurent dans [le README principal](../README.md).

Un replay des mêmes commandes crée de nouveaux offsets en Bronze. Silver et les prédictions dédupliquent par `order_id`.
