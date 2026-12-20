# Fiche de proposition : BikeFlow

**Binôme** : Safaa HASSANI · Ayoub LAFDAIGUI — **Encadrante** : Mme Soukaina Gouraguine (EMSI) — **Date** : [jj/mm/aaaa]
**Validation de l'enseignant** : [ ] validé — [nom, date] *(à obtenir et à joindre ; ce document ne vaut pas validation)*

## 1. Titre et problème métier
**BikeFlow : prévision de la disponibilité des vélos en libre-service (Citi Bike, New York) à +30 et +60 minutes.**
Une station vide prive l'usager de vélo ; une station pleine l'empêche de rendre le sien. L'exploitant redistribue les vélos par camion,
mais sans anticipation. Objectif : prévoir quelles stations seront vides ou pleines dans 30/60 min pour prioriser les tournées.

## 2. Sources de données
| Source | Nature | Volume | Accès |
|---|---|---|---|
| GBFS `station_status` (Citi Bike) | état des ~2 500 stations, mis à jour chaque minute | ≈ 0,7 M lignes/jour à 5 min | **flux** (Kafka Connect HTTP Source → Kafka) |
| GBFS `station_information` | référentiel (position, capacité) | ≈ 2 500 lignes | flux (Kafka Connect, toutes les 6 h) |
| Open-Meteo | météo horaire / courante | faible | API (collecteur → Kafka) et CSV historique |
| Trajets mensuels Citi Bike | un trajet par ligne | plusieurs M de lignes par mois (≈ 1,7 Go pour 2 mois) | fichiers CSV (batch) |
| Abonnés (synthétiques) | données personnelles fictives pour la démo RGPD | 3 000 | CSV généré |

## 3. Architecture : Lambda
Gros historique (trajets mensuels, publiés en différé) **et** besoin de faible latence (état des stations) : deux sources de rythmes différents.
Chemin *batch* (fichiers) et chemin *speed* (Kafka) sont réconciliés dans Gold ; la logique métier est écrite une seule fois (`src/bikeflow/transforms.py`)
pour éviter le risque de duplication. Détail et limites : `docs/ARCHITECTURE.md`. Médaillon Bronze / Silver / Gold sur Delta Lake.

## 4. Question prédictive et indicateurs de décision
* **Prédictif** : nombre de vélos par station à +30 et +60 min (régression GBT, Spark MLlib), comparé à la persistance.
* **Indicateurs** : taux de rupture par quartier et par heure ; stations à risque (vide/pleine) à 30 min ; erreur du modèle vs persistance ;
  effet de la météo sur la disponibilité ; fraîcheur et débit de la chaîne (Grafana).

## 5. Données personnelles et RGPD
Les flux GBFS, la météo et les trajets publics ne contiennent pas de donnée personnelle. La partie RGPD est démontrée sur des abonnés **100 % synthétiques** :
pseudonymisation (hachage salé), minimisation en Silver, agrégats avec seuil k ≥ 5 en Gold, droit à l'effacement, limitation de conservation,
catalogue avec classification des colonnes et contrôle automatique « aucune donnée personnelle en Silver/Gold ». Voir `docs/RGPD.md`.

## 6. Rôles et stack
| Rôle | Étudiant | Périmètre |
|---|---|---|
| A : ingestion, lakehouse, qualité | [Safaa HASSANI / Ayoub LAFDAIGUI : à préciser] | Kafka Connect, collecteur, couche speed, Bronze/Silver, batch, Great Expectations |
| B : analytics et ML | [à préciser] | transformations, Gold, cube, réconciliation, features, MLlib, évaluation |
| C : orchestration, visualisation, gouvernance | [à préciser] | Airflow, MLflow, Superset, Grafana, catalogue, sécurité, RGPD |

**Stack** : Kafka (KRaft) + Kafka Connect (Castorm HTTP Source), Spark 3.5 (Structured Streaming, SQL, MLlib), Delta Lake 3.2, Great Expectations,
Airflow, MLflow, PostgreSQL (couche de service), Superset, Grafana, Docker Compose (local, 16 Go de RAM).
