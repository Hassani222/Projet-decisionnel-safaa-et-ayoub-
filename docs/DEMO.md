# Guide de démonstration — BikeFlow

Projet « Processus décisionnel Big Data », EMSI 2026-2027 · Safaa HASSANI · Ayoub LAFDAIGUI · encadrante : Mme Soukaina Gouraguine.

Ce guide déroule la démonstration de bout en bout, de l'ingestion jusqu'au tableau de bord, en huit étapes. Pour chaque étape :
la commande exacte (PowerShell, à lancer depuis le dossier du dépôt), la **sortie réelle** obtenue sur la machine du projet le
20/12/2026 (Windows 11, Docker Desktop, VM Docker de 8,7 Go) et ce qu'il faut montrer au jury. Les chiffres évoluent avec le temps :
ce sont des exemples réels, pas des valeurs à retrouver à l'identique.

| Scénario | Durée | Usage |
|---|---|---|
| **A. Démonstration en soutenance** (plateforme déjà alimentée) | ≈ 15 min | le jour J : on montre chaque étape sur des données réelles déjà collectées |
| **B. Installation complète depuis zéro** | 30 à 45 min, puis plusieurs heures de collecte | reproduire le projet sur un autre poste (README, sections 6 à 9) |

> **Pourquoi deux scénarios ?** Le modèle a besoin d'historique (au moins 60 minutes continues par station pour prévoir, plusieurs jours
> pour bien apprendre) et l'entraînement demande ≈ 3 Go de mémoire. On ne peut donc pas tout lancer de zéro devant le jury : on prépare la veille.

## 0. La veille de la soutenance

1. **Brancher le PC et désactiver la mise en veille** (Paramètres → Système → Alimentation : « Jamais ») : une mise en veille coupe la collecte, or `predict` a besoin de 60 minutes de relevés continus.
2. Démarrer la plateforme (étape 1) et laisser la collecte tourner plusieurs heures.
3. Lancer le DAG **seul**, tableaux de bord arrêtés (étape 5), vérifier que les 12 tâches sont vertes, puis remettre le DAG en pause.
4. Ouvrir à l'avance les onglets : Kafka UI (8085), Airflow (8080), MLflow (5000), Superset (8088), Grafana (3000), et s'y connecter.
5. **Plan B** : toutes les captures réelles sont dans [`docs/livrables/captures/`](livrables/captures/) ; si une interface ne répond pas, on montre la capture et la sortie enregistrée dans ce guide.

## Étape 1 — Démarrer l'application avec Docker Compose

```powershell
Copy-Item .env.example .env                        # première fois seulement, puis changer les mots de passe
docker compose up -d kafka kafka-init postgres      # socle : bus de messages + base de service
docker compose --profile connect up -d --build      # Kafka Connect + enregistrement des 2 connecteurs
docker compose --profile weather up -d              # météo Open-Meteo -> Kafka
docker compose --profile core up -d speed           # couche speed : Kafka -> Bronze -> Silver -> Gold
docker compose --profile sim-live up -d simulator-live   # 200 stations simulées, toutes les 30 s
docker compose --profile orchestration up -d        # Airflow + MLflow
docker compose --profile viz up -d                  # Superset + Grafana
docker compose --profile tools up -d kafka-ui       # exploration de Kafka
docker compose ps
```

**Sortie réelle** (20/12/2026, extrait de `docker compose ps`, colonne des ports retirée) :

```text
SERVICE             STATUS
airflow             Up 2 hours
collector-weather   Up 42 hours
connect             Up 42 hours (healthy)
grafana             Up 4 hours
kafka               Up 42 hours (healthy)
kafka-ui            Up 4 hours
mlflow              Up 42 hours
postgres            Up 42 hours (healthy)
simulator-live      Up 4 hours
speed               Up 3 minutes
superset            Up 4 hours (healthy)
```

**À montrer** : les services du socle sont *healthy* ; expliquer les **profils** (on ne lance pas tout en même temps sur 8,7 Go).
Ici `speed` venait d'être relancé par son chien de garde (voir « Erreurs fréquentes »).

## Étape 2 — Charger ou générer le jeu de données

**Données simulées** (aucun accès Internet nécessaire) :

```powershell
docker compose --profile jobs run --rm jobs python scripts/generate_sample_data.py --days 7 --stations 200 --out data
```

**Sortie réelle** (même script, lancé le 20/12/2026 avec `--days 1 --stations 20 --out /tmp/demo_gen`, dossier temporaire supprimé ensuite) :

```text
850 trajets -> /tmp/demo_gen/trips/sim_trips.csv
25 heures de météo -> /tmp/demo_gen/weather/sim_weather.csv
```

Le jeu simulé complet (7 jours, 200 stations) est versionné : `data/trips/sim_trips.csv` (8,7 Mo) et `data/weather/sim_weather.csv`.

**Données réelles** (historique Citi Bike et météo archivée) :

```powershell
python scripts/download_trips.py --months 202610 202611 --out data/trips
python scripts/download_weather.py --start 2026-10-01 --end 2026-11-30 --out data/weather/weather.csv
```

Sur la machine du projet, ces deux mois représentent 8 fichiers CSV et 1,7 Go dans `data/trips/real/` (non versionnés).

## Étape 3 — Ingestion : API GBFS → Kafka Connect → Kafka

```powershell
curl.exe -s http://localhost:8083/connectors
curl.exe -s http://localhost:8083/connectors/bikeflow-gbfs-status/status
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gbfs.station_status
```

**Sortie réelle** (20/12/2026, 18:55 UTC) :

```text
["bikeflow-gbfs-information","bikeflow-gbfs-status"]
{"name":"bikeflow-gbfs-status","connector":{"state":"RUNNING","worker_id":"connect:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"connect:8083"}],"type":"source"}

__consumer_offsets
connect-configs
connect-offsets
connect-status
gbfs.station_information
gbfs.station_status
weather.current

gbfs.station_status:0:1601197
gbfs.station_status:1:1466389
gbfs.station_status:2:1613504
```

**À montrer** : les deux connecteurs `RUNNING` (ingestion sans code applicatif, exigence du cahier des charges), les topics, et le nombre
de messages reçus par partition (≈ 4,7 millions au total). Dans Kafka UI (http://localhost:8085), ouvrir `gbfs.station_status` et afficher un message.

![Kafka UI : topics du projet](livrables/captures/kafkaui_topics.png)

## Étape 4 — Prétraitement et validation des données (Bronze → Silver)

La couche speed lit Kafka toutes les 10 s, écrit le brut en **Bronze**, puis, toutes les 15 s, type, déduplique (`MERGE`) et contrôle
chaque lot avec **Great Expectations** avant d'écrire en **Silver** ; les lignes rejetées partent en quarantaine avec la règle violée.

```powershell
docker compose logs --tail 20 speed
Get-Content scripts/demo_queries.sql | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d serving'
```

**Sortie réelle** (20/12/2026, démarrage de la couche speed puis section 3 de `scripts/demo_queries.sql`) :

```text
Couche speed démarrée : ['kafka_to_bronze', 'bronze_to_silver_status', 'bronze_to_silver_info', 'bronze_to_silver_weather']

== 3. Controles qualite (Great Expectations) des dernieres 24 h
       dataset       | regles | valeurs_controlees | valeurs_rejetees
---------------------+--------+--------------------+------------------
 station_information |      4 |                800 |                0
 station_status      |      5 |            3429000 |              540
 weather             |      4 |                424 |                0
 weather_batch       |      4 |              26128 |                0
```

**À montrer** : 19 règles au total (5 sur l'état des stations, 4 sur leurs caractéristiques, 4 sur la météo, 4 sur les trajets, 2 sur les abonnés),
dans `src/bikeflow/quality.py` ; une valeur contrôlée = une ligne × une règle. Les rares rejets du flux viennent notamment des messages
« sales » que le simulateur envoie exprès pour tester la quarantaine. Contrôle de fraîcheur fait par la première tâche du DAG (sortie réelle du 20/12) :

```text
Bronze : 4434525 messages, dernière ingestion il y a 0.1 h
OK : couche speed fraîche.
```

## Étape 5 — Exécuter le pipeline ML (Airflow + MLflow)

```powershell
docker compose stop superset grafana kafka-ui simulator-live   # libère ≈ 0,7 Go pendant l'entraînement
docker compose exec airflow airflow dags unpause bikeflow_lambda
docker compose exec airflow airflow dags trigger bikeflow_lambda
# suivre dans http://localhost:8080 (Graph), puis :
docker compose exec airflow airflow dags pause bikeflow_lambda
docker compose --profile viz --profile tools --profile sim-live up -d superset grafana kafka-ui simulator-live
```

Le DAG `bikeflow_lambda` enchaîne 12 tâches, une à la fois (`max_active_tasks = 1`) : contrôle de la couche speed → dimension station →
trajets, météo, abonnés (batch) → cube Gold et réconciliation → entraînement → prévisions → évaluation → publication → catalogue et maintenance.
L'exécution complète du 19/12/2026 a duré ≈ 1 h 10. **Ne la lancez pas devant le jury** : montrez la dernière exécution réussie.

**Sorties réelles** (exécution lancée le 20/12/2026 à 18:05 UTC, journaux des tâches dans Airflow) :

```text
[gold] dim_station : 2720 stations, 112 quartiers, 23 sans capacité (exclues du ML)
[silver] 1633 heures de météo
[rgpd] silver=2509 abonnés pseudonymisés ; gold=146 groupes publiés (95 supprimés car effectif < 5)
[gold] cube : lignes par chemin = {'speed': 131003, 'batch': 2173675, 'both': 26169}
[réconciliation] heures communes=26169 corr=-0.107736847067613 mae=5.0591157476403374
Lignes : total=411209 train=318836 test=82584
Created version '4' of model 'bikeflow_h30'.
h+30 min : RMSE=3.568 MAE=1.922 | persistance RMSE=2.917 MAE=1.472 | gain=-22.3%
Created version '4' of model 'bikeflow_h60'.
h+60 min : RMSE=4.182 MAE=2.451 | persistance RMSE=3.427 MAE=1.869 | gain=-22.1%
```

![Airflow : les 12 tâches du DAG bikeflow_lambda](livrables/captures/airflow_graph.png)

**À montrer** : le graphe du DAG (toutes les tâches vertes), le journal de `train_model`, puis dans MLflow (http://localhost:5000)
l'expérience `bikeflow-availability`, l'essai `h60` et le modèle enregistré `bikeflow_h60` version 4.
Dire honnêtement que le modèle **ne bat pas encore la persistance** (erreur RMSE plus élevée d'environ 22 % aux deux horizons).

![MLflow : essai h60 du 20/12/2026](livrables/captures/mlflow_run.png)

## Étape 6 — Générer les prévisions

La tâche `predict` part du dernier état de chaque station et prévoit le stock à +30 et +60 min ; une station est « à risque » si la prévision
donne au plus 1 vélo ou au plus 1 borne libre. La tâche suivante compare les prévisions passées à ce qui s'est réellement produit.

```powershell
docker compose --profile jobs run --rm jobs python jobs/predict.py              # hors Airflow, si besoin
docker compose --profile jobs run --rm jobs python jobs/evaluate_predictions.py
```

**Sorties réelles** (20/12/2026) :

```text
[predict] 2497 stations prédites ; 602 à risque de rupture/saturation dans 30 min
[évaluation] h+30 min : MAE=2.392 (persistance 1.565) sur 209 prévisions
[évaluation] h+60 min : MAE=2.373 (persistance 1.202) sur 5150 prévisions
```

Si aucune station n'a 60 minutes d'historique continu, `predict` affiche « Aucune station avec un historique récent complet (60 min) »
et se termine avec le code 2 : Airflow marque alors la tâche « skipped » au lieu d'« échec ».

## Étape 7 — Stocker les résultats (PostgreSQL)

Les tableaux de bord ne lisent jamais le lakehouse : `publish_serving` copie les tables utiles dans la base PostgreSQL `serving`,
que Superset et Grafana lisent avec le compte en lecture seule `bi_reader`.

**Sortie réelle** de `publish_serving` (20/12/2026) :

```text
[publish] tables PostgreSQL mises à jour : dim_station, station_hour_cube, kpi_neighborhood_hour, prediction_quality, reconciliation_report, model_metrics
```

```powershell
Get-Content scripts/demo_queries.sql | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d serving'
```

**Sortie réelle** (20/12/2026, 21:04 UTC, sections 1, 4, 5 et 6) :

```text
== 1. Tables publiees pour les tableaux de bord
     table_name     | lignes
--------------------+--------
 live_station_state |   2721
 predictions_latest |   2497
 prediction_quality |    313
 station_hour_cube  | 516611
 model_metrics      |      8
 data_catalog       |     15

== 4. Dernier entrainement : modele contre persistance (jeu de test)
         trained_at         | horizon_min | rmse | rmse_persistance | mae  | mae_persistance | n_train | n_test
----------------------------+-------------+------+------------------+------+-----------------+---------+--------
 2026-12-20 20:25:46.092803 |          30 | 3.57 |             2.92 | 1.92 |            1.47 |  318836 |  82584
 2026-12-20 20:25:46.092803 |          60 | 4.18 |             3.43 | 2.45 |            1.87 |  318836 |  82584

== 5. Previsions publiees et stations a risque dans 30 min
     releve_utilise      | stations_prevues | vont_se_vider | vont_se_remplir
-------------------------+------------------+---------------+-----------------
 2026-12-20 20:53:49.216 |             2497 |           564 |              38

== 6. Evaluation a posteriori des previsions publiees
 horizon_min | previsions | mae  | mae_persistance
-------------+------------+------+-----------------
          30 |        209 | 2.39 |            1.56
          60 |       5150 | 2.37 |            1.20
```

## Étape 8 — Afficher les résultats dans les tableaux de bord

**Superset** (http://localhost:8088, pilotage métier) se lit de haut en bas : situation actuelle (stations vides et pleines),
fiabilité du modèle (erreur contre persistance), où et quand (carte de chaleur des ruptures par quartier et par heure),
que faire (liste des stations à risque dans 30 minutes, avec leur nom).

![Superset : tableau de bord métier (20/12/2026, 21:05 UTC)](livrables/captures/superset_dashboard.png)

**Grafana** (http://localhost:3000, surveillance technique) : débit, latence, lignes rejetées, stations vides et pleines,
stations à risque ; rafraîchi toutes les 10 s.

![Grafana : surveillance temps réel (capture du 20/12/2026, relevé de 02:24 UTC)](livrables/captures/grafana_dashboard.png)

**Gouvernance** : le catalogue HTML (`governance/catalog_out/catalog.html`, généré par la tâche `catalog`) décrit les 15 tables et vérifie
qu'aucune colonne personnelle n'apparaît en Silver ou en Gold (sortie réelle du 20/12 : « [conformité] aucune colonne personnelle en Silver/Gold : OK »).
Démonstration RGPD (effacement d'un abonné fictif, conservation limitée) : README, section 13.

![Catalogue de métadonnées](livrables/captures/catalog.png)

## Erreurs fréquentes et solutions

| Symptôme | Cause | Solution |
|---|---|---|
| Airflow : scheduler « unhealthy », tâche tuée, journal « could not translate host name "postgres" » | mémoire de la VM Docker saturée (entraînement Spark + tableaux de bord + speed) : le DNS interne de Docker lâche | arrêter `superset grafana kafka-ui simulator-live` pendant le DAG ; si le scheduler reste « unhealthy » : `docker compose restart airflow`, puis relancer la tâche (`airflow tasks clear bikeflow_lambda -t <tâche> ...`) |
| `predict` marqué « skipped » | moins de 60 min d'historique continu (collecte arrêtée, mise en veille) | attendre une heure de collecte, puis relancer la tâche |
| `speed` redémarre, journal « [watchdog] arrêt de la couche speed : … sans progression depuis 1200 s » | un flux bloqué (souvent une connexion PostgreSQL suspendue sous forte charge) | rien à faire : Docker relance la couche, qui reprend depuis ses checkpoints ; si cela se répète, réduire la charge |
| Plus aucune donnée nouvelle après une pause | mise en veille de Windows | désactiver la mise en veille ; la collecte reprend seule au réveil |
| Superset : « Item with key "echarts_heatmap" is not registered » | type de graphique absent de Superset 4.0 | `docker cp superset/repair_dashboard.py bikeflow-superset-1:/tmp/` puis `docker compose exec superset python /tmp/repair_dashboard.py` |
| Superset : « The CSRF session token is missing » | cookie de session partagé avec Airflow sur `localhost` | corrigé par `SESSION_COOKIE_NAME` dans `superset/superset_config.py` ; vider les cookies de `localhost` ou utiliser une fenêtre privée |
| Superset : « Error importing dataset » | zip importé depuis la page *Datasets* | l'importer depuis *Dashboards → Import dashboards* |
| Grafana ou Superset : « No data » | la couche speed ne publie plus (arrêtée ou en rattrapage) | `docker compose logs speed` ; vérifier la fraîcheur avec la section 2 de `scripts/demo_queries.sql` |
| Connecteur Kafka Connect absent ou en échec | `connect-init` n'a pas tourné | `docker compose --profile connect up -d`, puis `curl.exe -s http://localhost:8083/connectors/bikeflow-gbfs-status/status` |
| Mots de passe refusés après modification de `.env` | les comptes sont créés au premier démarrage | `docker compose down -v` (efface les volumes et repart de zéro) |

## Arrêter proprement

```powershell
docker compose --profile "*" stop      # arrête tout, sans rien effacer
```

Ne lancez `docker compose down -v` que pour repartir de zéro : cette commande **efface** le lakehouse, Kafka et les bases.
