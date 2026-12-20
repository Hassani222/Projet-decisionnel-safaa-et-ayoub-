"""LIMITATION DE LA CONSERVATION (RGPD art. 5.1.e) : supprime les données plus anciennes que la durée définie par couche.

Durées (variables d'environnement) : BRONZE_RETENTION_DAYS=30, QUARANTINE_RETENTION_DAYS=14, SILVER_RETENTION_DAYS=365.
Le Gold agrégé (sans donnée personnelle) est conservé plus longtemps. Voir docs/RGPD.md et governance/catalog.yml.
"""
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow.spark_session import get_spark

BRONZE_D = int(os.getenv("BRONZE_RETENTION_DAYS", "30"))
QUARANTINE_D = int(os.getenv("QUARANTINE_RETENTION_DAYS", "14"))
SILVER_D = int(os.getenv("SILVER_RETENTION_DAYS", "365"))

# (chemin, colonne de date, jours)
RULES = [
    (C.P.bronze_kafka, "ingestion_ts", BRONZE_D),
    (C.P.bronze_trips, "ingestion_ts", BRONZE_D),
    (C.P.bronze_weather, "ingestion_ts", BRONZE_D),
    (C.P.bronze_subscribers, "ingestion_ts", BRONZE_D),
    (C.P.quarantine_status, "quarantined_at", QUARANTINE_D),
    (C.P.quarantine_trips, "quarantined_at", QUARANTINE_D),
    (C.P.silver_status, "event_ts", SILVER_D),
]


def main() -> int:
    spark = get_spark("bikeflow-retention", shuffle_partitions=2)
    for path, col, days in RULES:
        if not D.table_exists(spark, path):
            continue
        dt = DeltaTable.forPath(spark, path)
        dt.delete(F.col(col) < F.expr(f"current_timestamp() - INTERVAL {days} DAYS"))
        dt.vacuum(0)
        print(f"[rétention] {path} : lignes de plus de {days} jours supprimées")
    return 0


if __name__ == "__main__":
    sys.exit(main())
