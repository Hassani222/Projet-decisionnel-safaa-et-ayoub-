# Architecture BikeFlow : Lambda en médaillon

## Pourquoi Lambda ?

* **Gros historique** : plusieurs dizaines de millions de trajets par an, publiés par fichiers mensuels (en retard de plusieurs semaines). Un traitement *batch* est naturel.
* **Faible latence** : l'état des stations change chaque minute ; la prévision à 30 min n'a de valeur que si elle se base sur un état d'il y a quelques minutes. Un chemin *speed* est nécessaire.
* Les deux chemins n'ont **pas les mêmes sources ni le même rythme** (fichiers mensuels contre flux GBFS) : les unifier dans un seul flux (Kappa) obligerait à rejouer artificiellement des fichiers dans Kafka.

## Les deux chemins et leur réconciliation

| | Chemin batch | Chemin speed |
|---|---|---|
| Source | CSV de trajets, météo archivée | GBFS (stations) + météo courante via Kafka |
| Traitement | Spark batch, recalcul complet | Spark Structured Streaming, micro-lots de 10 s (Kafka → Bronze) et 15 s (Bronze → Silver) |
| Résultat | `gold/batch_flows_by_shortname` : départs, arrivées, solde net par station et heure | `gold/speed_station_hour` : stock moyen/min/max, % de temps vide ou plein, solde observé |
| Latence | jours | secondes à minutes |

**Réconciliation** (`transforms.reconcile`, exécutée par `jobs/gold_serving.py`) : jointure externe sur `(station_id, hour_ts)`, colonne `source_layer` (`batch`, `speed`, `both`),
`net_flow` = flux issu des trajets si disponible (le batch fait foi) sinon variation observée du stock. Un rapport (`gold/reconciliation_report`) mesure la corrélation et l'erreur
absolue entre les deux estimations du solde sur les heures présentes dans les deux chemins.

## Médaillon

| Couche | Contenu | Garanties |
|---|---|---|
| Bronze | Messages Kafka et CSV tels que reçus ; topic, partition, offset, horodatage d'ingestion, source | sans perte ; relecture possible |
| Silver | Types corrects, doublons supprimés (MERGE idempotent), contrôles Great Expectations à l'entrée | rejets conservés en quarantaine (`quarantine/*`) avec la règle violée |
| Gold | dimension station, agrégats speed/batch, cube, profils, prévisions, qualité des prévisions | consommé par SQL, ML, Superset, Grafana |

## Risques de Lambda et parades

| Risque | Parade dans le projet |
|---|---|
| Logique métier dupliquée dans deux codes | une seule bibliothèque de transformations (`transforms.py`) appelée par les deux chemins, testée unitairement |
| Divergence entre les deux chemins | `reconciliation_report` + priorité explicite au batch pour le solde net |
| Double maintenance / double infrastructure | tout dans un même dépôt, même image Docker, même stockage Delta |
| Historique GBFS court au démarrage | collecteur lancé tôt ; simulateur pour tester ; entraînement refusé en dessous d'un seuil de données |

## Machine learning

* Cible : nombre de vélos à +30 et +60 min (régression, GBTRegressor de Spark MLlib), un modèle par horizon.
* Variables : stock actuel et passé (5, 15, 30, 60 min), variations, capacité, ratio de remplissage, heure, jour, week-end, météo, profil historique de flux par station/jour/heure, quartier.
* Évaluation : découpage **temporel** (80 % passé / 20 % récent) avec un trou de 60 min, comparé à la **persistance** (« demain = aujourd'hui »). Un modèle n'est utile que s'il la bat.
* MLflow : paramètres, métriques, importance des variables, modèle enregistré (`bikeflow_h30`, `bikeflow_h60`).
* Suivi en production : `evaluate_predictions.py` compare chaque prévision passée à la réalité (erreur par quartier et par heure).

## Sécurité (local)

Comptes PostgreSQL séparés (écriture ETL / lecture BI seule), mots de passe dans `.env` (non versionné), Grafana et Superset en lecture seule sur la couche de service,
sel de pseudonymisation hors du code. **Limites** : pas de TLS ni d'authentification Kafka, un seul broker, pas de chiffrement du lac : acceptable en local, à renforcer en production.
