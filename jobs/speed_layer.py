"""COUCHE SPEED (rôle A) : Kafka -> Bronze -> Silver -> Gold, en continu.

Un seul processus Spark lance 4 requêtes en streaming :
  1. kafka -> bronze/kafka_raw            (brut, sans perte, avec topic/partition/offset et horodatage d'ingestion)
  2. bronze -> silver/station_status  + gold (agrégats horaires, état courant) + contrôles Great Expectations
  3. bronze -> silver/station_information
  4. bronze -> silver/weather_*

Lancement : docker compose --profile core up -d
"""
import logging
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, LongType, StringType, StructField, StructType, TimestampType,
)

from bikeflow import config as C
from bikeflow import speed
from bikeflow.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

BRONZE_SCHEMA = StructType(
    [
        StructField("topic", StringType()),
        StructField("partition", LongType()),
        StructField("offset", LongType()),
        StructField("kafka_ts", TimestampType()),
        StructField("key", StringType()),
        StructField("value", StringType()),
        StructField("ingestion_ts", TimestampType()),
        StructField("source", StringType()),
        StructField("ingest_date", DateType()),
    ]
)


def main() -> None:
    spark = get_spark("bikeflow-speed", shuffle_partitions=4)

    # La table Bronze doit exister avant que les flux Silver ne la lisent.
    spark.createDataFrame([], BRONZE_SCHEMA).write.format("delta").mode("ignore").partitionBy(
        "topic", "ingest_date"
    ).save(C.P.bronze_kafka)

    # 1) Kafka -> Bronze (aucune transformation : on garde le message tel que reçu)
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", C.KAFKA_BOOTSTRAP)
        .option("subscribePattern", r"gbfs\..*|weather\..*")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 300000)
        .load()
    )
    bronze = raw.select(
        F.col("topic"),
        F.col("partition").cast("long"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
    ).withColumn("ingestion_ts", F.current_timestamp()).withColumn("source", F.lit("kafka")).withColumn(
        "ingest_date", F.to_date("ingestion_ts")
    )
    q_bronze = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .partitionBy("topic", "ingest_date")
        .option("checkpointLocation", C.ckpt("bronze_kafka"))
        .trigger(processingTime="10 seconds")
        .queryName("kafka_to_bronze")
        .start(C.P.bronze_kafka)
    )

    # 2-4) Bronze -> Silver (un flux par type de message)
    def silver_stream(topic: str, fn, name: str):
        src = (
            spark.readStream.format("delta")
            .option("maxFilesPerTrigger", 200)
            .load(C.P.bronze_kafka)
            .where(F.col("topic") == topic)
        )
        return (
            src.writeStream.foreachBatch(fn)
            .option("checkpointLocation", C.ckpt(name))
            .trigger(processingTime="15 seconds")
            .queryName(name)
            .start()
        )

    queries = [
        q_bronze,
        silver_stream(C.TOPIC_STATUS, speed.process_status, "bronze_to_silver_status"),
        silver_stream(C.TOPIC_INFO, speed.process_info, "bronze_to_silver_info"),
        silver_stream(C.TOPIC_WEATHER, speed.process_weather, "bronze_to_silver_weather"),
    ]
    print("Couche speed démarrée :", [q.name for q in queries], flush=True)
    watchdog(spark, queries)


def _progress_age_s(q) -> float | None:
    """Âge (s) du dernier rapport de progression d'un flux. Spark en émet même sans données (toutes les ~10 s)."""
    lp = q.lastProgress
    if not lp or not lp.get("timestamp"):
        return None
    ts = datetime.strptime(lp["timestamp"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds()


def watchdog(spark, queries) -> None:
    """Remplace awaitAnyTermination(), qui peut rester bloqué indéfiniment si le moteur Spark meurt en interne
    (vu après un gel de Docker : "Cannot find endpoint: CoarseGrainedScheduler"). On quitte avec le code 1 si un flux
    s'arrête ou ne progresse plus : Docker relance le conteneur, qui reprend sur ses checkpoints (aucune perte)."""
    stall_s = float(os.getenv("SPEED_STALL_SECONDS", "1200"))
    started = time.time()
    while True:
        time.sleep(30)
        try:
            if spark.sparkContext._jsc.sc().isStopped():
                raise RuntimeError("SparkContext arrêté")
            for q in queries:
                if not q.isActive:
                    raise RuntimeError(f"flux {q.name} arrêté : {q.exception()}")
                age = _progress_age_s(q)
                if age is None:
                    age = time.time() - started  # pas encore de 1er rapport (1er lot volumineux)
                if age > stall_s:
                    raise RuntimeError(f"flux {q.name} sans progression depuis {age:.0f} s")
        except Exception as exc:  # noqa: BLE001  (py4j, flux en échec, blocage)
            print(f"[watchdog] arrêt de la couche speed : {exc}", flush=True)
            os._exit(1)  # pas de spark.stop() : il peut lui-même rester bloqué


if __name__ == "__main__":
    main()
