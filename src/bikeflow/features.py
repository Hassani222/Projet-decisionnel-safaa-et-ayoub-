"""Feature engineering pour la prévision du nombre de vélos par station.

Un SEUL code construit les features à l'entraînement ET à la prédiction (évite le décalage train/serving).

Principe : on découpe le temps en "buckets" de 5 minutes, on garde le dernier relevé de chaque station par bucket,
puis on attache à chaque (station, bucket) :
  - les valeurs passées exactes (retards de 5, 15, 30, 60 min), par jointure sur bucket - k ;
  - les valeurs futures exactes (cibles à +30 et +60 min), par jointure sur bucket + k  [entraînement seulement].
Une jointure sur le bucket garantit un décalage de temps exact, même si des relevés manquent (une fonction de fenêtre
lag() décalerait de "n lignes", pas de "n minutes").
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

BUCKET_SECONDS = 300
LAGS = (1, 3, 6, 12)            # en buckets de 5 min -> 5, 15, 30, 60 min
HORIZONS = {30: 6, 60: 12}      # minutes -> nombre de buckets

NUMERIC_FEATURES = (
    ["bikes", "docks", "capacity", "bikes_ratio", "delta_5", "delta_30"]
    + [f"bikes_lag{k}" for k in LAGS]
    + ["hour", "dow", "is_weekend", "temp_c", "precip_mm", "wind_kmh", "weather_missing", "hist_net_flow"]
)
CATEGORICAL_FEATURES = ["neighborhood"]


def bucketize(status: DataFrame) -> DataFrame:
    """Dernier relevé de chaque station dans chaque tranche de 5 minutes."""
    b = status.withColumn("bucket", (F.unix_timestamp("event_ts") / BUCKET_SECONDS).cast("long"))
    w = Window.partitionBy("station_id", "bucket").orderBy(F.col("event_ts").desc())
    return (
        b.withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select("station_id", "bucket", "event_ts", "bikes", "docks")
    )


def build_features(
    base: DataFrame,
    dim_station: DataFrame,
    weather_hourly: DataFrame,
    profile: DataFrame | None,
    with_labels: bool,
) -> DataFrame:
    """base = sortie de bucketize(). Renvoie une ligne par (station, bucket) avec features (+ cibles y30, y60)."""
    f = base
    for k in LAGS:
        lag = base.select("station_id", (F.col("bucket") + k).alias("bucket"), F.col("bikes").alias(f"bikes_lag{k}"))
        f = f.join(lag, ["station_id", "bucket"], "left")
    if with_labels:
        for minutes, k in HORIZONS.items():
            lead = base.select("station_id", (F.col("bucket") - k).alias("bucket"), F.col("bikes").alias(f"y{minutes}"))
            f = f.join(lead, ["station_id", "bucket"], "left")

    # Dimension station : stations sans capacité connue (ou 0) exclues, car le ratio et les bornes n'ont pas de sens.
    dim = dim_station.select("station_id", "capacity", "neighborhood").where(F.col("capacity") > 0)
    f = f.join(dim, "station_id", "inner")

    f = f.withColumn("hour_ts", F.date_trunc("hour", "event_ts")).join(
        weather_hourly.select("hour_ts", "temp_c", "precip_mm", "wind_kmh"), "hour_ts", "left"
    )
    f = f.withColumn("hour", F.hour("event_ts")).withColumn("dow", F.dayofweek("event_ts"))
    f = f.withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))

    if profile is not None:
        f = f.join(
            profile.select("station_id", "dow", "hour", "hist_net_flow"), ["station_id", "dow", "hour"], "left"
        )
    else:
        f = f.withColumn("hist_net_flow", F.lit(None).cast("double"))

    f = (
        f.withColumn("weather_missing", F.col("temp_c").isNull().cast("int"))
        .fillna({"temp_c": 10.0, "precip_mm": 0.0, "wind_kmh": 10.0, "hist_net_flow": 0.0})
        .withColumn("bikes_ratio", F.col("bikes") / F.col("capacity"))
        .withColumn("delta_5", (F.col("bikes") - F.col("bikes_lag1")).cast("double"))
        .withColumn("delta_30", (F.col("bikes") - F.col("bikes_lag6")).cast("double"))
        .withColumn("neighborhood", F.coalesce("neighborhood", F.lit("inconnu")))
    )
    # Lignes exploitables : tous les retards présents (et les cibles pour l'entraînement).
    required = [f"bikes_lag{k}" for k in LAGS] + ([f"y{m}" for m in HORIZONS] if with_labels else [])
    return f.dropna(subset=required)
