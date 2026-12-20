# Gouvernance des données

## Périmètre

Les identifiants de commande et de client permettent les jointures et les contrôles de doublons. La ville et l'État peuvent aider à l'analyse géographique. Les données brutes et les messages Kafka contiennent ces champs. Les dashboards exposent des agrégats.

## Mesures proposées

- Réserver les données brutes et les identifiants aux personnes chargées de l'ingestion et des contrôles. Fournir aux analystes les agrégats nécessaires à leur travail.
- Utiliser les identifiants Olist pseudonymes pour les jointures. En production, traiter la correspondance éventuelle comme une donnée à accès limité.
- Définir une durée de conservation avec le responsable métier et le responsable de traitement. Appliquer ensuite cette durée aux fichiers, versions Delta, checkpoints, messages et sauvegardes.
- Conserver les rapports de validation et les identifiants de runs pour tracer les transformations. Les rapports de qualité ne doivent pas contenir de valeurs personnelles en erreur.

## Limites

Ces mesures constituent une stratégie pédagogique. La conformité réglementaire exige une analyse du contexte réel, des finalités, des droits des personnes et des responsabilités. Les données du projet ne suffisent pas à démontrer une conformité RGPD.
