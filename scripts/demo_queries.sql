-- Requetes de demonstration sur la base de service "serving" (lecture seule).
-- PowerShell : Get-Content scripts/demo_queries.sql | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d serving'

\echo '== 1. Tables publiees pour les tableaux de bord'
SELECT 'live_station_state' AS table_name, count(*) AS lignes FROM live_station_state
UNION ALL SELECT 'predictions_latest', count(*) FROM predictions_latest
UNION ALL SELECT 'prediction_quality', count(*) FROM prediction_quality
UNION ALL SELECT 'station_hour_cube', count(*) FROM station_hour_cube
UNION ALL SELECT 'model_metrics', count(*) FROM model_metrics
UNION ALL SELECT 'data_catalog', count(*) FROM data_catalog;

\echo '== 2. Etat en direct : stations vides et pleines au dernier releve'
SELECT max(event_ts) AS dernier_releve,
       count(*) FILTER (WHERE bikes = 0) AS stations_vides,
       count(*) FILTER (WHERE docks = 0) AS stations_pleines
FROM live_station_state;

\echo '== 3. Controles qualite (Great Expectations) des dernieres 24 h'
SELECT dataset, count(DISTINCT rule) AS regles, sum(element_count) AS valeurs_controlees,
       sum(unexpected_count) AS valeurs_rejetees
FROM quality_results
WHERE run_ts > now() - interval '24 hours'
GROUP BY dataset ORDER BY dataset;

\echo '== 4. Dernier entrainement : modele contre persistance (jeu de test)'
SELECT trained_at, horizon_min, round(rmse::numeric, 2) AS rmse, round(baseline_rmse::numeric, 2) AS rmse_persistance,
       round(mae::numeric, 2) AS mae, round(baseline_mae::numeric, 2) AS mae_persistance, n_train, n_test
FROM model_metrics
WHERE trained_at = (SELECT max(trained_at) FROM model_metrics)
ORDER BY horizon_min;

\echo '== 5. Previsions publiees et stations a risque dans 30 min'
SELECT max(as_of_ts) AS releve_utilise, count(*) AS stations_prevues,
       count(*) FILTER (WHERE risk_empty_30) AS vont_se_vider,
       count(*) FILTER (WHERE risk_full_30) AS vont_se_remplir
FROM predictions_latest;

\echo '== 6. Evaluation a posteriori des previsions publiees'
SELECT horizon_min, n AS previsions, round(mae::numeric, 2) AS mae, round(mae_persistence::numeric, 2) AS mae_persistance
FROM prediction_quality
WHERE neighborhood = 'TOUS'
ORDER BY horizon_min;
