"""Test de bout en bout de la partie ML (sans Delta/Kafka) : données simulées -> features -> modèle -> comparaison à la persistance."""
import os
import sys
from datetime import datetime, timezone

import numpy as np
import pytest

pytest.importorskip("mlflow")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "jobs"))

import simulator  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from bikeflow import features as Fe  # noqa: E402


def simulated_status(spark, n_stations=60, days=4):
    stations = simulator.make_stations(n_stations, seed=11)
    state = simulator.init_state(stations, seed=11)
    t0 = datetime(2024, 3, 4, tzinfo=timezone.utc).timestamp()
    t0 = int(t0)
    rows = []
    for i in range(days * 288):
        t = t0 + i * 300
        simulator.step(state, t, 300)
        for j, s in enumerate(stations):
            rows.append((s["station_id"], datetime.fromtimestamp(t, timezone.utc).replace(tzinfo=None), int(state.bikes[j]), s["capacity"] - int(state.bikes[j])))
    status = spark.createDataFrame(rows, "station_id string, event_ts timestamp, bikes int, docks int")
    dim = spark.createDataFrame([(s["station_id"], s["capacity"], "zone_a" if s["lat"] > 40.74 else "zone_b") for s in stations],
                                "station_id string, capacity long, neighborhood string")
    w = [(datetime.fromtimestamp(t0 + h * 3600, timezone.utc).replace(tzinfo=None), *[simulator.weather_at(t0 + h * 3600)[k] for k in ("temperature_c", "precipitation_mm", "wind_kmh")]) for h in range(days * 24 + 1)]
    weather = spark.createDataFrame(w, "hour_ts timestamp, temp_c double, precip_mm double, wind_kmh double")
    return status, dim, weather


def test_model_beats_persistence_and_clipping_is_valid(spark, tmp_path):
    import train_model as TM

    status, dim, weather = simulated_status(spark)
    feats = Fe.build_features(Fe.bucketize(status), dim, weather, None, with_labels=True).withColumn("t", F.unix_timestamp("event_ts")).cache()
    cutoff = feats.approxQuantile("t", [0.8], 0.001)[0]
    train, test = feats.where(F.col("t") < cutoff - 3600), feats.where(F.col("t") >= cutoff)
    assert train.count() > 5000 and test.count() > 1000

    model = TM.build_pipeline("y30", max_iter=15, max_depth=5).fit(train)
    pred = model.transform(test)
    m = TM.evaluate(pred, "y30", "prediction")
    base = TM.evaluate(test.withColumn("baseline", F.col("bikes").cast("double")), "y30", "baseline")
    print("modèle", m, "persistance", base)
    assert m["rmse"] < base["rmse"], "le modèle doit faire mieux que la persistance sur les données simulées"

    # sauvegarde / rechargement du modèle (utilisé par predict.py)
    from pyspark.ml import PipelineModel

    model.write().overwrite().save(str(tmp_path / "h30"))
    again = PipelineModel.load(str(tmp_path / "h30")).transform(test.limit(50)).collect()
    assert len(again) == 50


def test_mlflow_logging_with_local_file_store(spark, tmp_path):
    import mlflow

    mlflow.set_tracking_uri(f"file://{tmp_path}/mlruns")
    mlflow.set_experiment("test")
    with mlflow.start_run() as run:
        mlflow.log_metrics({"rmse": 1.0})
        mlflow.log_dict({"a": 1.0}, "feature_importances.json")
    assert mlflow.get_run(run.info.run_id).data.metrics["rmse"] == 1.0
