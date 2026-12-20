# Dashboard BikeFlow

`bikeflow_dashboard.zip` est l'export natif Superset du dashboard **BikeFlow — pilotage des stations et prévisions**. Il contient le dashboard, ses six graphiques, les cinq datasets utilisés et la définition de la connexion PostgreSQL.

## Importer

1. Démarrer Superset avec `docker compose --profile viz up -d`.
2. Dans Superset, ouvrir la liste **Dashboards** et choisir **Import dashboards**.
3. Sélectionner `superset/bikeflow_dashboard.zip`.
4. Activer **Overwrite / Remplacer les objets existants** pour mettre à jour le dashboard et ses graphiques.
5. Vérifier la connexion **BikeFlow Serving** à la base `serving` et renseigner son mot de passe si Superset le demande.

> **Attention** : importer le zip depuis la page **Datasets** échoue (« Error importing dataset ») : c'est un export de *dashboard*.
> Le mot de passe demandé est celui du compte lecture seule `bi_reader` (`BI_PASSWORD` du `.env`).

## Réparer le dashboard sans passer par l'interface

Si des graphiques affichent « Unexpected error » (import d'une ancienne version, graphique supprimé…), ce script remet les six graphiques,
leur *query context* et la mise en page, puis exécute chaque requête pour vérification :

```powershell
docker cp superset/repair_dashboard.py bikeflow-superset-1:/tmp/repair_dashboard.py
docker compose exec superset python /tmp/repair_dashboard.py
```

Les agrégations utilisées par les graphiques sont incluses directement dans leur configuration. Il n'est pas nécessaire d'ajouter les mesures à la main dans Superset.

Le dashboard couvre les ruptures par quartier et heure, les stations vides et pleines, les stations à risque à 30 minutes, la qualité des prévisions et l'évolution des vélos avec la météo.

Les tables de service sont créées par les jobs du projet (`jobs/speed_layer.py`, `jobs/predict.py`, `jobs/evaluate_predictions.py` et `jobs/publish_serving.py`). Les graphiques afficheront des données après l'exécution de la chaîne d'ingestion et de publication.

## Démonstration avec données incluses

Les fichiers synthétiques versionnés se trouvent dans `data/trips/sim_trips.csv` et `data/weather/sim_weather.csv`. Pour afficher un état de stations qui évolue toutes les 30 secondes, lancer le traitement Spark (`docker compose --profile core up -d speed`) puis le producteur synthétique continu (`docker compose --profile sim-live up -d simulator-live`). Le dashboard se rafraîchit automatiquement toutes les 30 secondes.

Pour arrêter le flux de démonstration : `docker compose --profile sim-live stop simulator-live`.
