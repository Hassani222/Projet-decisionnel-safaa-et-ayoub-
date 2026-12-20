"""Scoring : prévisions à +30 et +60 min pour chaque station (dernier relevé disponible) -> Gold + PostgreSQL."""
import argparse
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import features as Fe
from bikeflow import pg
from bikeflow.schemas import PROFILE_SCHEMA, WEATHER_SCHEMA
from bikeflow.spark_session import get_spark


def clip(pred_col: str):
    return F.greatest(F.lit(0.0), F.least(F.col("capacity").cast("double"), F.round(F.col(pred_col), 0)))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-hours", type=int, default=3)
    ap.add_argument("--max-age-min", type=int, default=30, help="ignorer les stations dont le dernier relevé est plus ancien")
    args = ap.parse_args()
    spark = get_spark("bikeflow-predict", shuffle_partitions=4)

    status = D.read_or_none(spark, C.P.silver_status)
    dim = D.read_or_none(spark, C.P.gold_dim_station)
    if status is None or dim is None:
        print("Données manquantes : lancez la couche speed et build_station_dim.py.")
        return 2
    try:
        models = {h: PipelineModel.load(f"{C.P.model_dir}/h{h}") for h in Fe.HORIZONS}
    except Exception:  # noqa: BLE001
        print("Aucun modèle entraîné : lancez jobs/train_model.py d'abord.")
        return 2

    weather = D.read_or_empty(spark, C.P.silver_weather_hourly, WEATHER_SCHEMA)
    profile = D.read_or_empty(spark, C.P.gold_profile, PROFILE_SCHEMA)
    max_ts = status.agg(F.max("event_ts")).first()[0]
    recent = status.where(F.col("event_ts") >= F.lit(max_ts) - F.expr(f"INTERVAL {args.window_hours} HOURS"))
    feats = Fe.build_features(Fe.bucketize(recent), dim, weather, profile, with_labels=False)

    w = Window.partitionBy("station_id").orderBy(F.col("bucket").desc())
    latest = feats.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    latest = latest.where(F.col("event_ts") >= F.lit(max_ts) - F.expr(f"INTERVAL {args.max_age_min} MINUTES")).persist()
    if latest.count() == 0:
        print("Aucune station avec un historique récent complet (60 min). Les relevés sont-ils à jour ?")
        return 2

    out = latest.select("station_id", "neighborhood", "capacity", F.col("event_ts").alias("as_of_ts"), F.col("bikes").alias("bikes_now"))
    for h, model in models.items():
        p = model.transform(latest).select("station_id", F.col("prediction").alias(f"raw_{h}"))
        out = out.join(p, "station_id", "left")
        out = out.withColumn(f"pred_bikes_{h}", clip(f"raw_{h}")).drop(f"raw_{h}")
    out = (
        out.withColumn("risk_empty_30", F.col("pred_bikes_30") <= 1)
        .withColumn("risk_full_30", (F.col("capacity") - F.col("pred_bikes_30")) <= 1)
        .withColumn("risk_empty_60", F.col("pred_bikes_60") <= 1)
        .withColumn("risk_full_60", (F.col("capacity") - F.col("pred_bikes_60")) <= 1)
        .withColumn("generated_at", F.current_timestamp())
    )
    D.append(out, C.P.gold_predictions)
    pg.safe(pg.overwrite_table, out, "predictions_latest")
    n_risk = out.where("risk_empty_30 or risk_full_30").count()
    print(f"[predict] {out.count()} stations prédites ; {n_risk} à risque de rupture/saturation dans 30 min", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
