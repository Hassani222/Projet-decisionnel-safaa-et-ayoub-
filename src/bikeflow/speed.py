"""Couche speed : traitement de chaque micro-lot lu depuis Bronze (alimenté par Kafka).

Une fonction par type de flux. Chacune : parse -> contrôle qualité (GX) -> quarantaine -> Silver -> Gold -> métriques.
Les écritures Delta utilisent MERGE : rejouer un lot (reprise après panne) ne crée aucun doublon.
"""
from __future__ import annotations

import logging
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import pg
from bikeflow import quality as Q
from bikeflow import transforms as T

log = logging.getLogger("bikeflow.speed")

METRICS_SCHEMA = StructType(
    [
        StructField("ts", TimestampType()),
        StructField("stream", StringType()),
        StructField("batch_id", LongType()),
        StructField("rows_in", LongType()),
        StructField("rows_valid", LongType()),
        StructField("rows_rejected", LongType()),
        StructField("gx_success", BooleanType()),
        StructField("max_event_ts", TimestampType()),
        StructField("latency_s", DoubleType()),
        StructField("duration_s", DoubleType()),
    ]
)


def _quality(spark: SparkSession, parsed: DataFrame, rules, dataset: str, batch_id: int) -> bool:
    """Great Expectations sur le lot entrant. Résultats conservés en Delta et publiés pour Grafana."""
    rows = Q.validate_gx(parsed, rules, dataset, batch_id)
    qdf = Q.to_df(spark, rows)
    D.append(qdf, C.P.gold_quality)
    pg.safe(pg.append_table, qdf, "quality_results")
    return all(r["success"] for r in rows)


def _metrics(spark, stream, batch_id, n_in, n_valid, gx_ok, max_event_ts, t0, n_rejected) -> None:
    """rows_rejected = lignes mises en QUARANTAINE (règles qualité). n_in − n_valid compterait aussi les doublons
    éliminés par la déduplication, qui ne sont pas des erreurs (ex. Kafka Connect republie une station inchangée)."""
    now = time.time()
    latency = None if max_event_ts is None else now - max_event_ts.timestamp()
    row = (
        _utcnow(), stream, int(batch_id), int(n_in), int(n_valid), int(n_rejected), bool(gx_ok),
        max_event_ts, latency, now - t0,
    )
    df = spark.createDataFrame([row], METRICS_SCHEMA)
    pg.safe(pg.append_table, df, "speed_metrics")


def _utcnow():
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(tzinfo=None)


# ----------------------------------------------------------------------------- station_status
def process_status(batch_df: DataFrame, batch_id: int) -> None:
    spark = batch_df.sparkSession
    t0 = time.time()
    raw = batch_df.persist()
    try:
        n_in = raw.count()
        if n_in == 0:
            return
        parsed = T.parse_status(raw).persist()
        gx_ok = _quality(spark, parsed, Q.STATUS_RULES, "station_status", batch_id)
        valid, invalid = Q.split(parsed, Q.STATUS_RULES)

        rejected = invalid.select(
            "topic", "partition", "offset", "ingestion_ts", "raw_value", "rejected_rules"
        ).withColumn("quarantined_at", F.current_timestamp())
        if not rejected.isEmpty():
            D.append(rejected, C.P.quarantine_status)

        silver = T.to_silver_status(valid).persist()
        n_valid = silver.count()
        if n_valid > 0:
            D.upsert(
                spark, silver, C.P.silver_status, keys=["station_id", "event_ts", "event_date"],
                partition_by=["event_date"],
            )
            _update_gold(spark, silver)
        max_ts = silver.agg(F.max("event_ts")).first()[0]
        silver.unpersist()
        parsed.unpersist()
        _metrics(spark, "station_status", batch_id, n_in, n_valid, gx_ok, max_ts, t0, invalid.count())
    finally:
        raw.unpersist()


def _update_gold(spark: SparkSession, new_silver: DataFrame) -> None:
    """Met à jour les agrégats horaires (heures touchées par ce lot) et l'état courant des stations."""
    # 1) agrégats horaires : on recalcule uniquement les (station, heure) touchées, à partir de tout le Silver
    touched = new_silver.select("station_id", F.date_trunc("hour", "event_ts").alias("hour_ts")).distinct()
    dates = [r[0] for r in new_silver.select("event_date").distinct().collect()]
    history = (
        spark.read.format("delta").load(C.P.silver_status)
        .where(F.col("event_date").isin(dates))
        .withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
        .join(touched, ["station_id", "hour_ts"], "left_semi")
    )
    hourly = T.aggregate_status_hourly(history)
    D.upsert(spark, hourly, C.P.gold_speed_hour, keys=["station_id", "hour_ts"], update=True)

    # 2) état courant : dernier relevé connu de chaque station
    latest = (
        new_silver.groupBy("station_id")
        .agg(
            F.max("event_ts").alias("event_ts"),
            F.max_by("bikes", "event_ts").alias("bikes"),
            F.max_by("ebikes", "event_ts").alias("ebikes"),
            F.max_by("docks", "event_ts").alias("docks"),
            F.max_by("is_renting", "event_ts").alias("is_renting"),
            F.max_by("is_returning", "event_ts").alias("is_returning"),
        )
    )
    D.upsert(spark, latest, C.P.gold_live_state, keys=["station_id"], update=True, update_condition="s.event_ts > t.event_ts")
    _publish_live_state(spark)


def _publish_live_state(spark: SparkSession) -> None:
    live = spark.read.format("delta").load(C.P.gold_live_state)
    info = D.read_or_none(spark, C.P.silver_info)
    if info is not None:
        latest_info = (
            info.withColumn("_rn", F.row_number().over(_latest_window("station_id", "updated_ts")))
            .where("_rn = 1")
            .select("station_id", "name", "lat", "lon", "capacity")
        )
        live = live.join(latest_info, "station_id", "left")
    pg.safe(pg.swap_table, live, "live_station_state")   # jamais vue vide par les dashboards


def _latest_window(key: str, order_col: str):
    from pyspark.sql import Window

    return Window.partitionBy(key).orderBy(F.col(order_col).desc())


# ----------------------------------------------------------------------------- station_information
def process_info(batch_df: DataFrame, batch_id: int) -> None:
    spark = batch_df.sparkSession
    t0 = time.time()
    n_in = batch_df.count()
    if n_in == 0:
        return
    parsed = T.parse_info(batch_df).persist()
    gx_ok = _quality(spark, parsed, Q.INFO_RULES, "station_information", batch_id)
    valid, invalid = Q.split(parsed, Q.INFO_RULES)
    if not invalid.isEmpty():
        D.append(
            invalid.select("topic", "partition", "offset", "ingestion_ts", "raw_value", "rejected_rules")
            .withColumn("quarantined_at", F.current_timestamp()),
            C.P.quarantine_info,
        )
    silver = T.to_silver_info(valid)
    n_valid = silver.count()
    if n_valid > 0:
        D.upsert(spark, silver, C.P.silver_info, keys=["station_id", "updated_ts"])
    parsed.unpersist()
    _metrics(spark, "station_information", batch_id, n_in, n_valid, gx_ok, None, t0, invalid.count())


# ----------------------------------------------------------------------------- météo
def process_weather(batch_df: DataFrame, batch_id: int) -> None:
    spark = batch_df.sparkSession
    t0 = time.time()
    n_in = batch_df.count()
    if n_in == 0:
        return
    parsed = T.parse_weather(batch_df).persist()
    gx_ok = _quality(spark, parsed, Q.WEATHER_RULES, "weather", batch_id)
    valid, invalid = Q.split(parsed, Q.WEATHER_RULES)
    if not invalid.isEmpty():
        D.append(
            invalid.select("topic", "partition", "offset", "ingestion_ts", "raw_value", "rejected_rules")
            .withColumn("quarantined_at", F.current_timestamp()),
            C.P.quarantine_weather,
        )
    obs = T.to_silver_weather_obs(valid)
    n_valid = obs.count()
    if n_valid > 0:
        D.upsert(spark, obs, C.P.silver_weather_obs, keys=["observed_ts"])
        hours = obs.select(F.date_trunc("hour", "observed_ts").alias("hour_ts")).distinct()
        all_obs = (
            spark.read.format("delta").load(C.P.silver_weather_obs)
            .withColumn("hour_ts", F.date_trunc("hour", "observed_ts"))
            .join(hours, "hour_ts", "left_semi")
        )
        # le flux met à jour la moyenne de l'heure en cours, mais ne remplace jamais une valeur fournie par le batch (archive officielle)
        D.upsert(spark, T.weather_hourly(all_obs), C.P.silver_weather_hourly, keys=["hour_ts"],
                 update=True, update_condition="t.source <> 'batch'")
    parsed.unpersist()
    _metrics(spark, "weather", batch_id, n_in, n_valid, gx_ok, None, t0, invalid.count())
