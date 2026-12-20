"""COUCHE BATCH : météo horaire historique (CSV Open-Meteo) -> Bronze -> Silver weather_hourly.

Usage : python jobs/batch_weather.py [--input data/weather]
Le batch fait foi : il remplace les moyennes horaires déjà calculées depuis le flux.
"""
import argparse
import sys

from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import pg
from bikeflow import quality as Q
from bikeflow import transforms as T
from bikeflow.spark_session import get_spark


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="/opt/bikeflow/data/weather")
    args = ap.parse_args()
    spark = get_spark("bikeflow-batch-weather")
    try:
        raw = (
            spark.read.option("header", True).option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.csv").csv(args.input)
        )
    except AnalysisException:
        print(f"Aucun CSV météo dans {args.input}. Lancez scripts/download_weather.py ou scripts/generate_sample_data.py.")
        return 2

    bronze = (
        raw.withColumn("source_file", F.input_file_name())
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source", F.lit("open-meteo-archive"))
    )
    existing = D.read_or_none(spark, C.P.bronze_weather)
    if existing is not None:
        bronze = bronze.join(existing.select("source_file").distinct(), "source_file", "left_anti")
    if bronze.count():
        D.append(bronze, C.P.bronze_weather)

    bronze_all = spark.read.format("delta").load(C.P.bronze_weather)
    obs = T.weather_csv_to_obs(bronze_all).persist()
    rows = Q.validate_gx(obs, Q.WEATHER_RULES, "weather_batch", 0)
    qdf = Q.to_df(spark, rows)
    D.append(qdf, C.P.gold_quality)
    pg.safe(pg.append_table, qdf, "quality_results")
    valid, invalid = Q.split(obs, Q.WEATHER_RULES)
    if invalid.count():
        D.append(invalid.withColumn("quarantined_at", F.current_timestamp()), C.P.quarantine_weather)
    hourly = T.weather_hourly(valid)
    D.upsert(spark, hourly, C.P.silver_weather_hourly, keys=["hour_ts"], update=True)
    print(f"[silver] {hourly.count()} heures de météo", flush=True)
    obs.unpersist()
    return 0


if __name__ == "__main__":
    sys.exit(main())
