"""Schémas explicites des tables Gold, utilisés pour lire une table absente comme une table vide."""
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

BATCH_SCHEMA = StructType(
    [
        StructField("short_name", StringType()), StructField("hour_ts", TimestampType()),
        StructField("departures", LongType()), StructField("arrivals", LongType()),
        StructField("net_flow_batch", DoubleType()),
    ]
)
PROFILE_SCHEMA = StructType(
    [
        StructField("short_name", StringType()), StructField("dow", IntegerType()), StructField("hour", IntegerType()),
        StructField("hist_departures", DoubleType()), StructField("hist_arrivals", DoubleType()),
        StructField("hist_net_flow", DoubleType()), StructField("n_days", LongType()),
    ]
)
SPEED_SCHEMA = StructType(
    [
        StructField("station_id", StringType()), StructField("hour_ts", TimestampType()), StructField("n_obs", LongType()),
        StructField("avg_bikes", DoubleType()), StructField("min_bikes", IntegerType()), StructField("max_bikes", IntegerType()),
        StructField("bikes_first", IntegerType()), StructField("bikes_last", IntegerType()),
        StructField("pct_empty", DoubleType()), StructField("pct_full", DoubleType()), StructField("net_flow_speed", DoubleType()),
    ]
)
WEATHER_SCHEMA = StructType(
    [
        StructField("hour_ts", TimestampType()), StructField("temp_c", DoubleType()), StructField("precip_mm", DoubleType()),
        StructField("wind_kmh", DoubleType()), StructField("source", StringType()),
    ]
)
