# Fiche de contribution — BikeFlow

Projet « Processus décisionnel Big Data », EMSI 2026-2027 · encadrante : Mme Soukaina Gouraguine.
Version PDF à signer : [`livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf`](livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf).

> **Répartition proposée, à confirmer.** Ce document présente une répartition équilibrée proposée (50 % / 50 %). Avant de le signer et de le remettre, les deux étudiants vérifient qu'il correspond au travail réellement effectué et le corrigent si besoin : aucun travail ne doit être attribué à tort.

## Répartition par étudiant

| Étudiant | Responsabilités | Livrables principaux | Part |
|---|---|---|---|
| **Safaa HASSANI** | • Analyse des besoins et définition de la problématique<br>• Recherche, collecte, génération et documentation des jeux de données<br>• Ingestion et prétraitement des données<br>• Participation au pipeline de machine learning<br>• Vérification de la qualité des données et tests<br>• Contribution au rapport<br>• Préparation de la soutenance orale | • Problématique et exigences : rapport, chapitres 2 à 4<br>• Données : `scripts/download_trips.py`, `download_weather.py`, `generate_sample_data.py`, `generate_subscribers.py`, `collector/simulator.py` ; README, section 8<br>• Ingestion : `connect/` (2 connecteurs Kafka Connect), `collector/collector.py`<br>• Prétraitement : `jobs/speed_layer.py`, `src/bikeflow/speed.py`, `transforms.py`, `jobs/batch_trips.py`, `batch_weather.py`<br>• Qualité : `src/bikeflow/quality.py` (19 règles Great Expectations, quarantaine), `tests/test_transforms.py`, `test_simulator.py` | **50 %** |
| **Ayoub LAFDAIGUI** | • Architecture du système et planification<br>• Développement backend et intégration<br>• Participation au pipeline de machine learning<br>• Tableaux de bord et visualisation des données<br>• Configuration Docker et déploiement<br>• Tests, validation et évaluation des performances<br>• Contribution au rapport<br>• Préparation de la soutenance orale | • Architecture Lambda et lakehouse médaillon : `docs/ARCHITECTURE.md` ; rapport, chapitre 6<br>• Backend : `src/bikeflow/` (`config.py`, `delta_utils.py`, `pg.py`, `spark_session.py`), `jobs/gold_serving.py`, `publish_serving.py`<br>• Tableaux de bord : `superset/` (pilotage métier), `grafana/` (surveillance temps réel)<br>• Déploiement : `docker-compose.yml` (16 services, profils), `docker/` (Dockerfiles, initialisation PostgreSQL), `.env.example`<br>• Validation : `docs/CDC_AUDIT.md` (conformité au cahier des charges, incidents et corrections) | **50 %** |
| **Total** | | | **100 %** |

Les fichiers cités indiquent où se trouve chaque partie du travail dans le dépôt ; ils ne valent pas attribution exclusive.

## Responsabilités partagées

Assurées ensemble, à parts égales (incluses dans la répartition ci-dessus).

| Responsabilité | Livrables associés |
|---|---|
| Planification du projet et décisions techniques | `docs/FICHE_PROPOSITION.md`, README |
| Validation de l'architecture | `docs/ARCHITECTURE.md` |
| Pipeline de machine learning et analyse des résultats | `src/bikeflow/features.py`, `jobs/train_model.py`, `predict.py`, `evaluate_predictions.py` ; suivi MLflow ; rapport, chapitre 9 |
| RGPD et gouvernance des données | `src/bikeflow/privacy.py`, `jobs/subscribers.py`, `gdpr_erase.py`, `retention.py`, `catalog.py`, `governance/catalog.yml`, `docs/RGPD.md` |
| Intégration et tests de bout en bout | `airflow/dags/bikeflow_lambda.py` (12 tâches), 24 tests automatiques (`tests/`), `docs/DEMO.md` |
| Documentation finale et présentation | rapport, présentation, guide de démonstration, cette fiche |

## Validation

| | Nom | Date | Signature |
|---|---|---|---|
| Étudiante | Safaa HASSANI | | |
| Étudiant | Ayoub LAFDAIGUI | | |
| Encadrante (visa) | Mme Soukaina Gouraguine | | |
