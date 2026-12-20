"""Maintenance du lakehouse : compaction des petits fichiers (le streaming en crée beaucoup) puis VACUUM."""
import sys

from delta.tables import DeltaTable

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow.spark_session import get_spark

TABLES = [C.P.bronze_kafka, C.P.silver_status, C.P.silver_info, C.P.silver_weather_obs, C.P.gold_speed_hour, C.P.gold_quality]


def main() -> int:
    spark = get_spark("bikeflow-maintenance", shuffle_partitions=4)
    for path in TABLES:
        if D.table_exists(spark, path):
            dt = DeltaTable.forPath(spark, path)
            dt.optimize().executeCompaction()
            dt.vacuum(168)  # 7 jours de "time travel" conservés
            print("optimisé :", path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
