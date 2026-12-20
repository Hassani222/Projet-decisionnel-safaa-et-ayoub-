"""Configuration centrale : chemins du lakehouse, Kafka, PostgreSQL. Tout vient de variables d'environnement."""
from __future__ import annotations

import os

LAKE_PATH = os.getenv("LAKE_PATH", "/lake").rstrip("/")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_DB = os.getenv("PG_DB", "serving")
PG_USER = os.getenv("PG_USER", "etl_writer")
PG_PASSWORD = os.getenv("PG_PASSWORD", "")
PG_URL = f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}"

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "")

TOPIC_STATUS = "gbfs.station_status"
TOPIC_INFO = "gbfs.station_information"
TOPIC_WEATHER = "weather.current"


def lake(*parts: str) -> str:
    return "/".join([LAKE_PATH, *parts])


class P:
    """Chemins des tables Delta (médaillon). Un seul endroit à modifier."""

    # Bronze : brut, tel que reçu
    bronze_kafka = lake("bronze", "kafka_raw")
    bronze_trips = lake("bronze", "trips_raw")
    bronze_weather = lake("bronze", "weather_raw")
    bronze_subscribers = lake("bronze", "subscribers_raw")
    # Silver : nettoyé, typé, dédupliqué
    silver_status = lake("silver", "station_status")
    silver_info = lake("silver", "station_information")
    silver_weather_obs = lake("silver", "weather_obs")
    silver_weather_hourly = lake("silver", "weather_hourly")
    silver_trips = lake("silver", "trips")
    silver_subscribers = lake("silver", "subscribers")
    # Quarantaine : lignes rejetées par les contrôles qualité
    quarantine_status = lake("quarantine", "station_status")
    quarantine_trips = lake("quarantine", "trips")
    quarantine_weather = lake("quarantine", "weather")
    quarantine_info = lake("quarantine", "station_information")
    # Gold : tables métier
    gold_dim_station = lake("gold", "dim_station")
    gold_speed_hour = lake("gold", "speed_station_hour")
    gold_live_state = lake("gold", "live_station_state")
    gold_batch_flows = lake("gold", "batch_flows_by_shortname")
    gold_batch_profile = lake("gold", "batch_profile_by_shortname")
    gold_batch_hour = lake("gold", "batch_station_hour")
    gold_profile = lake("gold", "profile_station_dow_hour")
    gold_cube = lake("gold", "station_hour_cube")
    gold_recon = lake("gold", "reconciliation_report")
    gold_predictions = lake("gold", "predictions")
    gold_pred_quality = lake("gold", "prediction_quality")
    gold_quality = lake("gold", "quality_results")
    gold_subscriber_usage = lake("gold", "subscriber_usage_by_neighborhood")
    gold_erasure_log = lake("gold", "erasure_log")
    # Modèles ML
    model_dir = lake("models")
    # Points de reprise du streaming
    ckpt = lake("_checkpoints")


def ckpt(name: str) -> str:
    return f"{P.ckpt}/{name}"
