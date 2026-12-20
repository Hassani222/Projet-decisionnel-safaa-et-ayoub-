# Audit du cahier des charges

État comparé au PDF, mis à jour le 19/12/2026 (≈ 03h UTC), complété le 20/12/2026 (≈ 03h puis 16h UTC). « Vérifié » = réellement **exécuté** sur la machine du groupe (Docker, 8,7 Go, 4 CPU).

## Exigences techniques

| Exigence du PDF | Vérifié |
|---|---|
| Ingestion en flux par **Kafka Connect** | Oui : 2 connecteurs HTTP Source RUNNING, ~2 500 stations Citi Bike réelles de Kafka jusqu'à PostgreSQL |
| Bronze / Silver / Gold sur **Delta Lake** | Oui : couche speed en continu ; batch : 8,87 M de trajets réels en Silver |
| **Great Expectations** à l'entrée de Silver | Oui : règles speed, trajets, abonnés ; rejets en quarantaine (seuls restent les messages « sales » volontaires du simulateur) |
| **Cube analytique** Spark SQL | Oui : station × heure × météo × quartier, lignes `speed` / `batch` / `both` |
| **MLlib** avec feature engineering, évalué | Oui : GBT par horizon, enregistré dans MLflow. **Résultats faibles**, voir ci-dessous |
| **DAG Airflow** + **MLflow** | Oui : exécution complète réussie le 19/12 (12 tâches, 01:26 → 02:37 UTC) |
| Dashboard **Superset** | Oui : 6 graphiques, requêtes vérifiées une à une, rendu vérifié dans le navigateur le 20/12 (capture dans `docs/livrables/captures/`) |
| Monitoring **Grafana** temps réel | Oui : 9 panneaux alimentés (capture du groupe) |
| Catalogue, sécurité, **RGPD** | Catalogue + contrôle « aucune donnée personnelle en Silver/Gold » : OK. Chaîne abonnés Bronze → Silver (pseudonymisé) → Gold : OK. Effacement vérifié le 19/12 : abonné fictif absent de Bronze et Silver, trace pseudonymisée, ancienne version illisible après VACUUM. Rétention : exécutée sans erreur sur Bronze, quarantaine et Silver |
| Lambda justifié, limites | `docs/ARCHITECTURE.md` |
| Jeu de données / générateur | Oui |
| Tests | 24 tests OK le 19/12 (≈ 4 min, dans l'image Spark) |

## Résultats ML (à citer tels quels dans le rapport)

Entraînement final du 20/12, 20:25 UTC (DAG, `--days 7`), 411 209 lignes : 318 836 d'entraînement / 82 584 de test, découpage temporel
(MLflow : essai parent `train-20261220-2025` 3fdc90b3, `h30` 15782a56, `h60` a320d5d3, enregistrés `bikeflow_h30` / `bikeflow_h60` v4) :

| Horizon | RMSE modèle | RMSE persistance | MAE modèle | MAE persistance | R² | Gain RMSE |
|---|---|---|---|---|---|---|
| +30 min | 3,57 | 2,92 | 1,92 | 1,47 | 0,943 | −22,3 % |
| +60 min | 4,18 | 3,43 | 2,45 | 1,87 | 0,922 | −22,1 % |

Pour mémoire, entraînement du 20/12 à 13:40 (301 014 / 76 470 lignes, v3) : RMSE 5,06 vs 4,66 (+30 min), 5,89 vs 5,96 (+60 min) ;
MAE 2,80 vs 2,19 et 3,57 vs 3,07. Entraînement du 19/12 (364 364 / 92 202 lignes) : RMSE 4,98 vs 4,77 (+30 min), 6,11 vs 6,38 (+60 min) ; MAE 2,87 vs 2,36 et 3,93 vs 3,53.

Évaluation des prévisions passées (`prediction_quality`, calculée le 20/12 à 16:10 UTC) : MAE 2,39 vs 1,56 (+30 min, 209 prévisions), 2,37 vs 1,20 (+60 min, 5 150 prévisions, dont les 2 497 du nouveau modèle). Le graphique Superset « Erreur moyenne » faisait la moyenne simple de toutes les lignes (quartier × heure, plus la ligne TOUS) et affichait 2,2 / 1,3 et 2,3 / 1,2 ; il est filtré sur `neighborhood = 'TOUS'` depuis le 20/12 16:39 UTC (`repair_dashboard.py`, zip réexporté) et affiche ces chiffres globaux.
**Le modèle ne bat pas la persistance.** Causes probables : historique surtout simulé ; relevés réels horodatés jusqu'ici au dernier changement
(`last_reported`) au lieu de l'heure du relevé (corrigé le 19/12, voir n° 9). Prévisions publiées le 19/12 : 2 697 stations dont 2 497 réelles, 420 à risque. Prévisions publiées le 20/12 à 14:59 UTC par le modèle v3 (relevés de 14:45) : 2 497 stations, toutes réelles (le simulateur, relancé à 14:08, n'avait pas encore 60 min d'historique), 316 à risque à +30 min (299 vont se vider, 17 se remplir). **Prévisions finales (chiffres du rapport)** publiées le 20/12 à 20:56 UTC par les modèles v4 (relevés de 20:53) : 2 497 stations, toutes réelles, 602 à risque à +30 min (564 vont se vider, 38 se remplir).

## Anomalies trouvées et corrigées

1. Compose et collecteur désynchronisés (services `connect`, `connect-init`, `collector-weather`, `simulator-live` et modes du collecteur manquants).
2. Enveloppe Kafka Connect non lue : 100 % des messages Connect rejetés. `transforms._parse` la déballe ; test ajouté.
3. `station_information` jamais publié par Connect (attente de 6 h avant la 1re requête) : `http.offset.initial`.
4. Connecteur interrogé toutes les 30 s au lieu de 5 min (mode « rattrapage » de Castorm) : `http.timer.catchup.interval.millis`.
5. MLflow : `sqlalchemy<2.1` épinglé dans Compose.
6. Quarantaine des trajets non idempotente : corrigé dans `jobs/batch_trips.py`.
7. Grafana : panneau texte « No data », accents abîmés.
8. Superset : métriques invalides, `echarts_heatmap` absent de Superset 4.0 (→ `heatmap`), mise en page en double, conflit de cookie avec Airflow (`SESSION_COOKIE_NAME`). Script `superset/repair_dashboard.py`.
9. Horodatage des relevés Connect : `event_ts` = heure du message Kafka, que Castorm pose à l'interrogation depuis que le connecteur ne lit plus `last_reported` comme horodatage (19/12) ; repli sur l'heure d'ingestion Bronze pour les anciens messages (horodatés 1970). Test ajouté. **Effet sur le modèle pas encore mesuré** (ré-entraîner après quelques heures de collecte).
13. Couche speed figée 16 h sans redémarrer (moteur Spark mort, `awaitAnyTermination()` bloqué) : surveillance dans `jobs/speed_layer.py` qui quitte si un flux s'arrête ou ne progresse plus depuis 20 min ; Docker relance. Vu fonctionner le 19/12 à 19:38.
14. Métrique « lignes rejetées » de Grafana : comptait aussi les doublons éliminés ; compte désormais les seules lignes mises en quarantaine.
10. DAG Airflow en échec : droits sur le lac (Spark en root, Airflow en uid 50000) → masque `002` (`spark_session.py`, `bikeflow/__init__.py`) ; manque de mémoire (3 jobs Spark en parallèle) → `max_active_tasks=1`.
11. Collecteur « de secours » lancé en même temps que Connect (doublons) : déplacé dans le profil `direct`.
12. `.wslconfig` créé comme dossier : remplacé par un vrai fichier (9 Go, 4 CPU).
15. Superset affichait 0 station vide ou pleine : la couche speed vidait `live_station_state` puis la remplissait (deux étapes), et Superset mettait en cache le résultat vide. Remplacement en une seule transaction PostgreSQL (`pg.swap_table`, appelé par `speed._publish_live_state`) : vérifié le 20/12 après redémarrage de la couche speed (aucune erreur de publication, table fraîche, 2 721 stations, droit de lecture de `bi_reader` conservé).
16. Lisibilité des tableaux de bord : noms de stations au lieu des identifiants (dataset virtuel `stations_a_risque` dans Superset, requête Grafana jointe à `dim_station`), titres en français, couleurs fixes par série. Zip Superset réexporté le 20/12.

## Limite de la machine

Avec **tout** lancé (Airflow ≈ 2,4 Go au repos, Superset, Grafana, speed, Kafka, Connect, MLflow) plus un entraînement de 3 Go, Docker sature :
il gèle et son DNS interne échoue (« Temporary failure in name resolution »). Les services repartent seuls, sans perte, mais **pour la démonstration,
lancez par phases** : ingestion + speed + Grafana d'abord ; Airflow seulement pour exécuter le DAG (Superset et Grafana arrêtés pendant l'entraînement).

## Reprise (dans l'ordre)

1. ~~Effacement et rétention~~ : vérifiés le 19/12 (voir le tableau plus haut).
2. Laisser la collecte tourner plusieurs heures (relevés bien datés depuis le 19/12, 19:30 UTC), puis relancer le DAG, Superset et Grafana arrêtés, et comparer les métriques ML au tableau ci-dessus.
3. Ouvrir le dashboard Superset (Ctrl+F5) et confirmer que les 6 graphiques s'affichent ; supprimer les graphiques d'essai « kpi » et « prediction_quality » s'ils ne servent pas.
4. Rapport : `docs/livrables/01_Rapport/BikeFlow_Rapport.pdf` (20 pages, captures réelles du 20/12, chiffres de ce document,
   exigences fonctionnelles et techniques, références) ; sources dans `docs/livrables/sources/`.
   Chiffres de l'entraînement final du 20/12 à 20:25 UTC et des prévisions de 20:56 UTC (voir le n° 9 ci-dessous).
5. Présentation : `docs/livrables/02_Presentation/BikeFlow_Soutenance.pptx` (14 diapositives dont « Méthodologie ML » et « RGPD et gouvernance »,
   logo EMSI, notes d'orateur, transitions et animations), rendu vérifié dans PowerPoint.
6. Guide de démonstration : `docs/DEMO.md` et `docs/livrables/03_Demonstration/BikeFlow_Guide_Demonstration.pdf` (commandes exactes,
   sorties réelles du 20/12, erreurs fréquentes). Fiche de contribution : `docs/FICHE_CONTRIBUTION.md` et
   `docs/livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf` (répartition 50/50 **proposée**, à confirmer par le binôme avant signature).
   Dépôt publié sur GitHub le 20/12 (branche `main`).
7. Airflow, incident du 20/12 : l'entraînement lancé à 01:45 UTC alors que Superset, Grafana et la couche speed tournaient a saturé la mémoire
   (tâche `train_model` sans signe de vie à 01:55), puis le DNS interne de Docker a lâché à 02:02 : le scheduler et le triggerer se sont arrêtés.
   Corrigé le 20/12 à 03:10 UTC : exécution `manual__2026-12-20T00:01:34` marquée en échec (`train_model` mort), **DAG mis en pause** pour qu'aucun
   entraînement ne reparte seul, conteneur redémarré ; scheduler et triggerer vérifiés « healthy », aucune erreur d'import.
   Pour ré-entraîner : `docker compose stop superset grafana kafka-ui simulator-live`, puis `docker compose exec airflow airflow dags unpause bikeflow_lambda`
   (ou lancer le DAG depuis l'interface) ; remettre en pause et redémarrer les tableaux de bord ensuite.
8. Airflow, second incident du 20/12 : `predict` relancé dans l'exécution `manual__2026-12-20T13:18:04` a réussi (14:59 UTC). La tâche suivante,
   `evaluate_predictions`, tournait alors que Superset, Grafana, Kafka UI et la couche speed étaient démarrés : mémoire disponible tombée à 0,7 Go,
   DNS interne de Docker perdu à partir de 15:02, scheduler et triggerer arrêtés à 15:09, tâche tuée (SIGTERM) à 15:11. Elle avait déjà vidé
   `prediction_quality` (écriture `pg.overwrite_table` = TRUNCATE puis INSERT) sans la remplir. État vérifié à 16:00 UTC : DAG en pause,
   exécution encore « running » (`evaluate_predictions` en attente d'un nouvel essai ; `publish_serving`, `catalog`, `maintenance` non lancés),
   scheduler à redémarrer. Réparé avec l'accord de l'utilisateur : speed arrêté à 16:08 UTC, Airflow redémarré (scheduler et triggerer
   « healthy »), DAG réactivé : `evaluate_predictions`, `publish_serving`, `catalog`, `maintenance` réussis, **exécution en succès à 16:20**
   (12 tâches sur 12), DAG remis en pause, speed relancé à 16:21. `prediction_quality` à nouveau remplie (313 lignes). Captures Superset
   et MLflow refaites (16:40 et 15:59 UTC), rapport et présentation régénérés. Amélioration possible (non faite) : écrire `prediction_quality` et
   `predictions_latest` avec `pg.swap_table`, qui garde l'ancien contenu si l'écriture échoue.
9. Exécution finale du 20/12, `manual__2026-12-20T18:05:09` (lancée depuis l'interface ; un doublon lancé à la même seconde a été
   marqué en échec). `batch_trips` repris par Airflow (2e tentative) après une perte du DNS interne de Docker à 18:40 ; Superset,
   Grafana, Kafka UI et le simulateur arrêtés à 19:14. `train_model` tué faute de mémoire à 19:36 (la couche speed occupait 2,9 Go),
   puis scheduler et triggerer arrêtés. Réparé avec l'accord de l'utilisateur : speed arrêté à 20:21 UTC, Airflow redémarré,
   entraînement réussi de 20:25 à 20:32 (modèles v4), exécution en succès à 20:47, DAG remis en pause ; `predict` y avait été sauté
   (relevés pas à jour pendant l'arrêt de speed). Speed relancé à 20:49 et à jour à 20:53 ; `predict`, `evaluate_predictions` et
   `publish_serving` relancés dans la même exécution (`airflow tasks run --local`) de 20:54 à 21:04, tableaux de bord arrêtés pendant
   ces tâches : 2 497 prévisions (relevés de 20:53), 602 à risque. **État final vérifié vers 21:05 UTC** : 12 tâches sur 12 réussies,
   DAG en pause, toutes les interfaces répondent (Superset, Grafana, Airflow, MLflow, Kafka UI, Kafka Connect), connecteurs RUNNING,
   2 721 stations à jour en direct. Captures MLflow (20:45) et Superset (21:05) refaites ; la capture Grafana de 02:24 est conservée
   (celle de 21:06 montrait surtout les incidents de la soirée).
