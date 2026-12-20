# BikeFlow : plateforme décisionnelle Big Data (architecture Lambda)

Prévision de la disponibilité des vélos en libre-service (Citi Bike, New York) à **+30 et +60 minutes**, de l'ingestion
des données jusqu'aux tableaux de bord. Projet « Processus décisionnel Big Data », EMSI (École Marocaine des Sciences de l'Ingénieur), année 2026-2027.

**Binôme** : Safaa HASSANI · Ayoub LAFDAIGUI — **Encadrante** : Mme Soukaina Gouraguine.

| Livrable | Fichier |
|---|---|
| Rapport technique (20 pages) | [`docs/livrables/01_Rapport/BikeFlow_Rapport.pdf`](docs/livrables/01_Rapport/BikeFlow_Rapport.pdf) |
| Présentation de soutenance (PowerPoint modifiable) | [`docs/livrables/02_Presentation/BikeFlow_Soutenance.pptx`](docs/livrables/02_Presentation/BikeFlow_Soutenance.pptx) |
| Guide de démonstration | [`docs/DEMO.md`](docs/DEMO.md) et [`docs/livrables/03_Demonstration/BikeFlow_Guide_Demonstration.pdf`](docs/livrables/03_Demonstration/BikeFlow_Guide_Demonstration.pdf) |
| Fiche de contribution individuelle | [`docs/livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf`](docs/livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf) |
| Captures réelles des interfaces | [`docs/livrables/captures/`](docs/livrables/captures/) |

> Les données peuvent être **réelles** (API GBFS Citi Bike, trajets publics, météo Open-Meteo) ou **simulées** (script fourni).
> Les abonnés utilisés pour la partie RGPD sont **100 % synthétiques**. Aucun mot de passe n'est versionné (`.env` est ignoré par Git).

## Sommaire

1. [Présentation du projet](#1-présentation-du-projet)
2. [Problématique](#2-problématique)
3. [Objectifs](#3-objectifs)
4. [Technologies utilisées](#4-technologies-utilisées)
5. [Architecture](#5-architecture)
6. [Installation](#6-installation)
7. [Déploiement avec Docker](#7-déploiement-avec-docker)
8. [Jeux de données](#8-jeux-de-données)
9. [Exécuter la chaîne complète](#9-exécuter-la-chaîne-complète)
10. [Tableaux de bord : accès et utilisation](#10-tableaux-de-bord--accès-et-utilisation)
11. [Résultats et évaluation](#11-résultats-et-évaluation)
12. [Limites du projet](#12-limites-du-projet)

Compléments : [RGPD](#13-démonstration-rgpd) · [Tests](#14-tests) · [Organisation du dépôt](#15-organisation-du-dépôt) ·
[Équipe](#16-équipe-et-contribution) · [Dépannage](#17-dépannage-rapide)

## 1. Présentation du projet

BikeFlow est une chaîne décisionnelle complète, déployée sur un seul poste avec Docker Compose :

* **ingestion en flux** de l'état des stations (API GBFS, toutes les 5 minutes) par Kafka Connect, et de la météo par un petit collecteur ;
* **lakehouse Delta Lake** en médaillon (Bronze → Silver → Gold), contrôlé par Great Expectations ;
* **chemin batch** sur l'historique public des trajets, **réconcilié** avec le chemin temps réel (architecture Lambda) dans un cube Spark SQL ;
* **modèles Spark MLlib** (un par horizon) suivis dans **MLflow**, orchestrés par **Airflow** ;
* **tableaux de bord** : Superset (pilotage métier) et Grafana (surveillance temps réel) ;
* **gouvernance** : catalogue de métadonnées, comptes séparés, pseudonymisation, droit à l'effacement, conservation limitée.

## 2. Problématique

Une station de vélos en libre-service est inutile quand elle est **vide** (aucun vélo à prendre) ou **pleine** (aucune borne pour rendre son vélo).
Le 19/12/2026 vers 21 h (heure de New York), **17 %** des 2 521 stations réelles suivies étaient dans l'un de ces deux cas (253 vides, 181 pleines).

> **Question de recherche** : peut-on prévoir, 30 à 60 minutes à l'avance, qu'une station va se vider ou se remplir,
> pour que l'opérateur agisse avant que l'usager ne soit bloqué ?

## 3. Objectifs

| Objectif | Ce qui permet de le vérifier |
|---|---|
| Collecter en continu l'état des stations et la météo | messages dans les topics Kafka, tables Bronze à jour |
| Fiabiliser les données | règles Great Expectations, quarantaine des lignes rejetées |
| Prévoir le stock à +30 et +60 min | modèles MLlib comparés à une référence simple (la persistance) |
| Restituer et gouverner | tableaux de bord Superset et Grafana, catalogue, mesures RGPD |

## 4. Technologies utilisées

| Besoin | Outil (version) | Pourquoi ce choix |
|---|---|---|
| Transport des messages | Apache Kafka 3.8.0 (mode KRaft) | journal rejouable, découple producteurs et consommateurs |
| Ingestion sans code | Kafka Connect + connecteur HTTP Source | exigence du cahier des charges ; lit l'API GBFS par simple configuration |
| Traitement batch et flux | Apache Spark 3.5.3 (Structured Streaming, Spark SQL) | un seul moteur et un seul code pour les deux chemins de la Lambda |
| Stockage du lakehouse | Delta Lake 3.2.0 | transactions ACID, `MERGE` idempotent, historique des versions |
| Qualité des données | Great Expectations 0.18.22 | règles déclaratives, rapport par règle, rejets traçables |
| Apprentissage | Spark MLlib (GBTRegressor) | s'exécute sur les mêmes DataFrames que le reste de la chaîne |
| Suivi des modèles | MLflow 2.17.2 | essais, métriques et registre des modèles |
| Orchestration | Apache Airflow 2.10.3 | DAG daté, reprises, journal de chaque tâche |
| Couche de service | PostgreSQL 16 | les tableaux de bord ne lisent jamais le lac directement |
| Tableau de bord métier | Apache Superset 4.0.2 | graphiques SQL, export versionnable (`bikeflow_dashboard.zip`) |
| Surveillance temps réel | Grafana 11.2.0 | rafraîchissement toutes les 10 s, tableau de bord provisionné par fichier |
| Exploration de Kafka | Kafka UI 0.7.2 | voir topics, messages et consommateurs pendant la démonstration |
| Déploiement | Docker Compose (16 services, regroupés en profils) | reproductible sur n'importe quel poste |

Dépendances Python des traitements : [`requirements-jobs.txt`](requirements-jobs.txt) (installées dans l'image Spark) ;
outils de test : [`requirements-dev.txt`](requirements-dev.txt).

## 5. Architecture

```mermaid
flowchart LR
  subgraph Sources
    G[API GBFS Citi Bike<br/>état des stations, 5 min]
    W[API Open-Meteo<br/>météo]
    T[CSV trajets mensuels<br/>historique]
  end
  G --> KC[Kafka Connect<br/>HTTP Source] --> K[(Kafka)]
  W --> C[Collecteur météo<br/>Python] --> K
  K --> B1[Bronze<br/>brut]
  B1 --> S1[Silver<br/>Great Expectations]
  S1 --> GS[Gold speed<br/>agrégats horaires<br/>état courant]
  T --> B2[Bronze] --> S2[Silver<br/>Great Expectations] --> GB[Gold batch<br/>flux par heure]
  GS & GB --> R{Réconciliation<br/>cube station x heure x météo x quartier}
  S1 --> ML[Spark MLlib<br/>GBT + MLflow]
  R --> ML --> P[Prévisions +30/+60 min]
  R & P --> PG[(PostgreSQL<br/>couche de service)]
  PG --> SS[Superset<br/>dashboard métier]
  PG --> GF[Grafana<br/>monitoring temps réel]
  AF[Airflow] -. orchestre .-> B2 & R & ML & PG
```

* **Lambda** : chemin *speed* (Kafka, temps réel) + chemin *batch* (fichiers, historique), fusionnés dans la couche Gold (`jobs/gold_serving.py`).
  Un seul code de transformation pour les deux chemins (`src/bikeflow/transforms.py`) : c'est notre réponse au risque de duplication de la logique métier.
* **Médaillon** : Bronze (brut) → Silver (typé, dédupliqué, contrôlé par Great Expectations, rejets en quarantaine) → Gold (tables métier).
* **Stockage** : Delta Lake sur un volume Docker partagé (`lake`). Pas de MinIO, pour économiser la RAM.
* Détails et justification : [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). Conformité : [`docs/RGPD.md`](docs/RGPD.md).
  État de vérification exigence par exigence : [`docs/CDC_AUDIT.md`](docs/CDC_AUDIT.md).

## 6. Installation

### Prérequis (Windows, 16 Go de RAM)

1. **WSL 2 + Docker Desktop** (`wsl --install` dans PowerShell administrateur, redémarrer, installer Docker Desktop avec le moteur WSL 2).
2. **Limiter la mémoire de Docker** : créez `C:\Users\<vous>\.wslconfig` :
   ```
   [wsl2]
   memory=12GB
   processors=4
   ```
   puis `wsl --shutdown` et relancez Docker Desktop.
3. **Git**, et un éditeur (VS Code).

### Récupérer le projet et configurer les secrets

```powershell
git clone https://github.com/Hassani222/Projet-decisionnel-safaa-et-ayoub-.git bikeflow
cd bikeflow
Copy-Item .env.example .env          # puis ouvrez .env et changez TOUS les mots de passe (lettres et chiffres)
```

Le fichier [`.env.example`](.env.example) liste toutes les variables (comptes PostgreSQL séparés, mots de passe Superset et Grafana,
sel de pseudonymisation RGPD, fréquence de collecte, mémoire Spark). Le vrai `.env` n'est **jamais** versionné.

## 7. Déploiement avec Docker

Ne démarrez **pas tout en même temps** : les 16 services sont regroupés en *profils*.

| Profil | Services | Rôle |
|---|---|---|
| *(aucun)* | `kafka`, `kafka-init`, `postgres` | socle : bus de messages et base de service |
| `connect` | `connect`, `connect-init` | ingestion GBFS par Kafka Connect (2 connecteurs) |
| `weather` | `collector-weather` | météo Open-Meteo → Kafka |
| `direct` | `collector` | secours sans Kafka Connect (jamais en même temps que `connect`) |
| `sim` / `sim-live` | `simulator` / `simulator-live` | 7 jours simulés en une fois / flux simulé continu (200 stations, toutes les 30 s) |
| `core` | `speed` | couche speed : Kafka → Bronze → Silver → Gold, en continu |
| `jobs` | `jobs` | conteneur Spark pour lancer un traitement à la main |
| `orchestration` | `airflow`, `mlflow` | DAG `bikeflow_lambda` et suivi des modèles |
| `viz` | `superset`, `grafana` | tableaux de bord |
| `tools` | `kafka-ui` | exploration de Kafka |

Images construites par le projet : [`docker/`](docker/) (Spark + Delta, Airflow, MLflow, Superset, Kafka Connect, collecteur).

```powershell
docker compose up -d kafka kafka-init postgres
docker compose --profile core build      # première fois : plusieurs minutes (téléchargement des jars Spark)
docker compose ps                        # état des conteneurs
```

## 8. Jeux de données

| Jeu de données | Origine | Contenu | Où |
|---|---|---|---|
| État des stations (GBFS) | API Citi Bike, `station_status` toutes les 5 min, `station_information` toutes les 6 h | vélos, vélos électriques, bornes libres, capacité, position | topics Kafka `gbfs.*` → Bronze/Silver |
| Trajets historiques | fichiers mensuels publics Citi Bike (`AAAAMM-citibike-tripdata.zip`) | départ, arrivée, stations, horaires, type d'usager | `data/trips/real/` (téléchargés par `scripts/download_trips.py`) |
| Météo | API Open-Meteo (courante et archivée) | température, précipitations, vent | topic `weather.current`, `data/weather/` |
| Données simulées | `scripts/generate_sample_data.py`, `collector/simulator.py` | 200 stations, trajets et météo cohérents | `data/trips/sim_trips.csv`, `data/weather/sim_weather.csv` (versionnés) |
| Abonnés (RGPD) | `scripts/generate_subscribers.py` | 100 % fictifs : prénom, nom, e-mail, année de naissance, station habituelle, consentement, nombre de trajets | `data/subscribers/` (non versionné, régénérable) |

Volumes mesurés sur la plateforme du projet (décembre 2026) : 8 870 416 trajets en Bronze, 8 867 379 en Silver après contrôle,
2 985 en quarantaine ; 2 721 stations suivies en direct (2 521 réelles + 200 simulées) ; cube Gold de 514 981 lignes.

Pour régénérer le jeu simulé : `docker compose --profile jobs run --rm jobs python scripts/generate_sample_data.py --days 7 --stations 200 --out data`.

## 9. Exécuter la chaîne complète

Le scénario pas à pas, avec les sorties attendues et des captures, est dans le **guide de démonstration** : [`docs/DEMO.md`](docs/DEMO.md).

### 9.1 Mode simulation (environ 30 à 45 min la première fois)

```powershell
docker compose up -d kafka kafka-init postgres
docker compose --profile core build
docker compose --profile core up -d speed            # couche speed : Kafka -> Bronze -> Silver -> Gold, en continu
docker compose --profile sim run --rm simulator      # envoie 7 jours simulés (200 stations) dans Kafka
```

Suivez l'avancement : `docker compose logs -f speed`. Puis lancez la partie batch et le ML, un traitement à la fois :

```powershell
docker compose --profile orchestration up -d mlflow   # train_model.py enregistre ses essais dans MLflow
docker compose --profile jobs run --rm jobs python scripts/generate_sample_data.py --days 7 --stations 200 --out data
docker compose --profile jobs run --rm jobs python jobs/build_station_dim.py
docker compose --profile jobs run --rm jobs python jobs/batch_weather.py
docker compose --profile jobs run --rm jobs python jobs/batch_trips.py
docker compose --profile jobs run --rm jobs python jobs/gold_serving.py
docker compose --profile jobs run --rm jobs python jobs/train_model.py
docker compose --profile jobs run --rm jobs python jobs/predict.py
docker compose --profile jobs run --rm jobs python jobs/evaluate_predictions.py
docker compose --profile jobs run --rm jobs python jobs/publish_serving.py
```

### 9.2 Mode réel (vraies données Citi Bike)

**Voie d'ingestion conforme au cahier des charges : Kafka Connect** (HTTP Source) lit l'API GBFS (`station_status` toutes les 5 min,
`station_information` toutes les 6 h) et publie dans Kafka sans code applicatif ; la météo vient du collecteur `weather-only`
(Connect ne lit que GBFS). La couche speed accepte l'enveloppe produite par Connect (`{"key","value","timestamp"}`) **et** le format du collecteur.

```powershell
docker compose up -d kafka kafka-init postgres
docker compose --profile connect up -d --build   # connect + connect-init (enregistre les 2 connecteurs : http://localhost:8083/connectors)
docker compose --profile weather up -d            # météo Open-Meteo -> Kafka
docker compose --profile core up -d speed         # Kafka -> Bronze -> Silver -> Gold
# (laisser tourner plusieurs jours pour avoir un historique de disponibilité !)
# Secours sans Connect : docker compose --profile direct up -d collector  (mode "live", mêmes topics ; jamais avec "connect" : doublons)
# Démo où le dashboard bouge toutes les 30 s : docker compose --profile sim-live up -d simulator-live
# historique des trajets (2 mois récents) et météo correspondante
python scripts/download_trips.py --months 202610 202611 --out data/trips
python scripts/download_weather.py --start 2026-10-01 --end 2026-11-30 --out data/weather/weather.csv
```
Puis les mêmes traitements qu'en 9.1 (sans `generate_sample_data.py`). **Laissez la collecte tourner dès que possible** : le ML a besoin d'historique de disponibilité
(l'historique des trajets ne contient pas le nombre de vélos par station). Optionnel : déposez un GeoJSON de quartiers dans
`data/reference/neighborhoods.geojson` (ex. « Neighborhood Tabulation Areas » de NYC Open Data) ; sinon une grille de ~2 km sert de « quartier ».

### 9.3 Orchestration par Airflow (recommandé)

```powershell
docker compose stop superset grafana simulator-live   # libérer la mémoire pendant l'entraînement (≈ 3 Go)
docker compose --profile orchestration up -d          # Airflow (8080) + MLflow (5000)
docker compose exec airflow airflow dags unpause bikeflow_lambda
docker compose exec airflow airflow dags trigger bikeflow_lambda
```

Le DAG `bikeflow_lambda` (12 tâches, une à la fois) enchaîne : contrôle de la couche speed → dimension station →
batch trajets / météo / abonnés → réconciliation Gold → entraînement (MLflow) → prévisions → évaluation → publication → catalogue et maintenance.
Remettez-le en pause après l'exécution (`airflow dags pause bikeflow_lambda`) puis relancez les tableaux de bord (`docker compose --profile viz up -d`).

## 10. Tableaux de bord : accès et utilisation

```powershell
docker compose --profile viz up -d              # Superset (8088) + Grafana (3000)
docker compose --profile tools up -d kafka-ui   # facultatif
```

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / mot de passe généré au premier démarrage (`docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`) |
| MLflow | http://localhost:5000 | aucun (poste local) |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` de `.env` |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` de `.env` |
| Kafka UI | http://localhost:8085 | aucun (profil `tools`) |
| Kafka Connect | http://localhost:8083/connectors | aucun (API REST) |

* **Superset** (pilotage métier) : *Dashboards → Import dashboards* avec `superset/bikeflow_dashboard.zip` (6 graphiques, 5 datasets,
  connexion en lecture seule `bi_reader`). Si un graphique est en erreur, `superset/repair_dashboard.py` recrée graphiques, couleurs et
  mise en page (voir [`superset/README.md`](superset/README.md)). Il se lit de haut en bas, en quatre questions :
  1. *Quelle est la situation ?* nombre de stations vides et pleines au dernier relevé ;
  2. *Le modèle est-il fiable ?* erreur moyenne du modèle contre la persistance, sur l'ensemble des prévisions évaluées ;
  3. *Où et quand ?* carte de chaleur des ruptures pour les 15 quartiers les plus touchés, heure par heure ;
  4. *Que faire ?* liste des stations à risque dans 30 minutes, avec leur nom, leur stock actuel et les prévisions.
* **Grafana** (surveillance temps réel) : le tableau de bord « BikeFlow : monitoring temps réel » est provisionné automatiquement
  (débit, latence, rejets qualité, stations vides / pleines, stations à risque), rafraîchi toutes les 10 s.
* **MLflow** : expérience `bikeflow-availability`, un essai parent par entraînement et un essai enfant par horizon (`h30`, `h60`) ;
  modèles enregistrés `bikeflow_h30` et `bikeflow_h60`.

## 11. Résultats et évaluation

**Chaîne complète** : le DAG `bikeflow_lambda` a réussi ses 12 tâches le 19/12/2026 (01:26 → 02:37 UTC). Le 20/12, l'exécution
`manual__2026-12-20T13:18:04` s'est terminée en succès (12 tâches sur 12) après une relance de `predict` et un redémarrage d'Airflow,
tombé faute de mémoire. L'exécution finale `manual__2026-12-20T18:05:09` a elle aussi réussi ses 12 tâches : entraînement à
20:25 UTC, prévisions publiées à 20:56 UTC (détail et incidents dans [`docs/CDC_AUDIT.md`](docs/CDC_AUDIT.md)).
24 tests automatiques réussis le 19/12.

**Modèle** (entraînement du 20/12 à 20:25 UTC par le DAG, 7 derniers jours, 318 836 lignes d'entraînement / 82 584 de test,
découpage temporel ; modèles `bikeflow_h30` et `bikeflow_h60` version 4 dans MLflow) :

| Horizon | RMSE modèle | RMSE persistance | MAE modèle | MAE persistance | R² |
|---|---|---|---|---|---|
| +30 min | 3,57 | 2,92 | 1,92 | 1,47 | 0,943 |
| +60 min | 4,18 | 3,43 | 2,45 | 1,87 | 0,922 |

Évaluation *a posteriori* des prévisions publiées (`prediction_quality`, 20/12) : MAE 2,39 contre 1,56 pour la persistance à +30 min
(209 prévisions), 2,37 contre 1,20 à +60 min (5 150 prévisions). Prévisions publiées le 20/12 à 20:56 UTC par les modèles v4 : 2 497 stations, dont 602 à risque à +30 min.

**Lecture honnête** : le modèle ne bat pas encore la persistance (« dans 30 minutes, la station aura autant de vélos que maintenant »).
Son erreur RMSE est plus élevée d'environ 22 % aux deux horizons, et la persistance reste meilleure en MAE. Le résultat dépend de
la période testée : l'entraînement précédent (20/12, 13:40) faisait légèrement mieux qu'elle à +60 min (RMSE 5,89 contre 5,96).
Le R² élevé traduit surtout le fait que le stock actuel explique déjà le stock futur. Cause principale : trop peu d'historique réel.

## 12. Limites du projet

* **Une seule machine** : l'entraînement (≈ 3 Go) en plus de la couche speed et des tableaux de bord sature la VM Docker (8,7 Go sur notre poste)
  et peut casser son DNS interne. Lancez par phases et arrêtez `superset`, `grafana` et le simulateur pendant l'entraînement.
  Une mise en veille de Windows interrompt aussi la collecte.
* **Peu d'historique réel** : le modèle ne bat pas encore la persistance (section 11).
* **Quartiers approximatifs** : sans GeoJSON, une grille de ~2 km remplace les vrais quartiers de New York.
* **Sources** : champs et URL vérifiés le 10/12/2026 pour GBFS (`station_status`, `station_information`) et la liste des fichiers de trajets.
  **Non vérifiés** : colonnes exactes de tous les CSV de trajets (le job s'arrête avec un message clair si une colonne manque) et API Open-Meteo (utilisée selon sa documentation).
* L'identifiant de station dans les trajets (`short_name`, ex. `6560.01`) est supposé égal au `short_name` du flux GBFS ; le cube Gold compte les lignes par chemin (`both`/`batch`/`speed`) : si `both` reste à 0, ce rapprochement ne fonctionne pas.
* **Réconciliation** : `net_flow_speed` (variation du stock) ≠ `net_flow_batch` (arrivées − départs) en réalité (camions de redistribution, vélos hors service) : on mesure leur cohérence (corrélation, erreur absolue) sans exiger l'égalité.
* **Sécurité de poste local** : pas d'authentification ni de TLS sur Kafka, un seul broker, lac non chiffré ; en production : SASL/TLS, secrets managés, stockage objet chiffré.
* **Catalogue léger** piloté par fichier (`governance/catalog.yml`) : OpenMetadata ou DataHub seraient plus complets mais trop gourmands en RAM sur 16 Go.
* **Airflow en mode « standalone »** : pratique pour un poste, inadapté à la production.

## 13. Démonstration RGPD

```powershell
docker compose --profile jobs run --rm jobs python scripts/generate_subscribers.py --n 3000
docker compose --profile jobs run --rm jobs python jobs/subscribers.py      # Bronze (PII) -> Silver (pseudonymisé) -> Gold (k >= 5)
docker compose --profile jobs run --rm jobs python jobs/catalog.py          # catalogue + contrôle "aucune donnée personnelle en Silver/Gold"
# droit à l'effacement : prenez un user_id dans data/subscribers/subscribers.csv
docker compose --profile jobs run --rm jobs python jobs/gdpr_erase.py --user-id <user_id>
docker compose --profile jobs run --rm jobs python jobs/retention.py        # limitation de la conservation
```
Le catalogue HTML est généré dans `governance/catalog_out/catalog.html`. Principes appliqués : [`docs/RGPD.md`](docs/RGPD.md).

## 14. Tests

Sans rien installer en local (utilise l'image Spark du projet, déjà construite) :

```powershell
docker run --rm -v "${PWD}:/opt/bikeflow" -w /opt/bikeflow bikeflow-spark:1 sh -c "pip install -q pytest==8.3.3 && python -m pytest -q -p no:cacheprovider"
```

Ou en local : `python -m venv .venv ; .\.venv\Scripts\Activate.ps1 ; pip install -r requirements-dev.txt ; pytest -q` (Java 17 requis).
24 tests (durée ≈ 4 à 7 min, Spark démarre) : simulateur, parsing et règles qualité (avec Great Expectations), agrégats, flux de trajets, réconciliation, features
(décalages temporels exacts), entraînement MLlib + comparaison à la persistance, pseudonymisation, seuil k, catalogue.

## 15. Organisation du dépôt

```
bikeflow/
├── docker-compose.yml      # les 16 services et leurs profils
├── .env.example            # modèle de configuration (le vrai .env n'est pas versionné)
├── connect/                # configuration des 2 connecteurs Kafka Connect
├── collector/              # collecteur météo et simulateur
├── src/bikeflow/           # bibliothèque commune : transformations, qualité, features, RGPD…
├── jobs/                   # traitements Spark (speed, batch, cube, ML, catalogue, RGPD)
├── airflow/dags/           # DAG bikeflow_lambda
├── superset/  grafana/     # tableaux de bord (export et provisionnement)
├── governance/             # catalogue des tables (catalog.yml)
├── docker/                 # Dockerfiles et initialisation PostgreSQL
├── scripts/                # téléchargement des données, génération de données simulées et d'abonnés fictifs
├── data/                   # données simulées versionnées ; données réelles téléchargées (non versionnées)
├── tests/                  # 24 tests automatiques
└── docs/                   # architecture, RGPD, audit, guide de démonstration, fiches
    └── livrables/          # 01_Rapport, 02_Presentation, 03_Demonstration, 04_Fiche_contribution, captures, sources
```

## 16. Équipe et contribution

Projet réalisé en binôme par **Safaa HASSANI** et **Ayoub LAFDAIGUI**, encadré par **Mme Soukaina Gouraguine**.
La répartition proposée (50 % / 50 %) et les responsabilités partagées sont détaillées dans la
[fiche de contribution](docs/FICHE_CONTRIBUTION.md) ; elle doit être confirmée par les deux étudiants avant signature.

## 17. Dépannage rapide

| Symptôme | Piste |
|---|---|
| `docker compose` très lent ou Windows qui rame | baissez `memory=` dans `.wslconfig`, n'activez pas tous les profils ensemble |
| `speed` redémarre en boucle | `docker compose logs speed` ; vérifiez que `kafka` est *healthy* ; après une mise en veille, le chien de garde relance la couche depuis ses checkpoints |
| `train_model.py` : « Pas assez de données » | attendez que la couche speed ait ingéré l'historique (ou relancez le simulateur) |
| `predict.py` marqué « skipped » | aucune station n'a 60 min d'historique continu : attendez une heure de collecte puis relancez la tâche |
| Airflow : scheduler « unhealthy », erreur « could not translate host name » | mémoire saturée pendant un traitement Spark : arrêtez les tableaux de bord, `docker compose restart airflow`, relancez la tâche |
| Superset : mauvais mot de passe | `docker compose logs superset`, mot de passe = `SUPERSET_ADMIN_PASSWORD` du `.env` au *premier* démarrage |
| Après modification de `.env` (mots de passe) | `docker compose down -v` (efface les volumes : tout recommence) |
