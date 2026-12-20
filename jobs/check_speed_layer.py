"""Contrôle de fraîcheur de la couche speed (utilisé comme première tâche du DAG Airflow).

Échoue si aucune donnée n'est arrivée, ou si la dernière ingestion date de plus de MAX_LAG_HOURS (défaut 24 h).
"""
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow.spark_session import get_spark


def main() -> int:
    spark = get_spark("bikeflow-check-speed", shuffle_partitions=2)
    bronze = D.read_or_none(spark, C.P.bronze_kafka)
    if bronze is None:
        print("ÉCHEC : Bronze Kafka absent. La couche speed n'a jamais tourné.")
        return 1
    last, n = bronze.agg(F.max("ingestion_ts"), F.count("*")).first()
    if last is None:
        print("ÉCHEC : Bronze vide.")
        return 1
    age_h = (datetime.now(timezone.utc).replace(tzinfo=None) - last).total_seconds() / 3600
    print(f"Bronze : {n} messages, dernière ingestion il y a {age_h:.1f} h")
    limit = float(os.getenv("MAX_LAG_HOURS", "24"))
    if limit > 0 and age_h > limit:
        print(f"ÉCHEC : dernière ingestion trop ancienne (> {limit} h). La couche speed est-elle démarrée ?")
        return 1
    print("OK : couche speed fraîche.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
