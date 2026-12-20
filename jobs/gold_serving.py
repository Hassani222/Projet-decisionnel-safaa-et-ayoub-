"""COUCHE DE SERVICE (Gold) : réconciliation des chemins batch et speed -> cube analytique.

Fusionne :  flux de trajets (batch, par short_name)  +  disponibilité observée (speed, par station_id)
Produit  :  gold/station_hour_cube (station x heure x météo x quartier), gold/profile_station_dow_hour,
            gold/reconciliation_report (cohérence entre les deux chemins).
"""
import sys

from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import transforms as T
from bikeflow.schemas import BATCH_SCHEMA, PROFILE_SCHEMA, SPEED_SCHEMA, WEATHER_SCHEMA
from bikeflow.spark_session import get_spark

def main() -> int:
    spark = get_spark("bikeflow-gold-serving")
    dim = D.read_or_none(spark, C.P.gold_dim_station)
    if dim is None:
        print("gold/dim_station absent : lancez jobs/build_station_dim.py d'abord.")
        return 2

    by_short = dim.where("short_name is not null").dropDuplicates(["short_name"]).select("short_name", "station_id")
    batch = (
        D.read_or_empty(spark, C.P.gold_batch_flows, BATCH_SCHEMA)
        .join(by_short, "short_name", "inner").drop("short_name")
    )
    profile = (
        D.read_or_empty(spark, C.P.gold_batch_profile, PROFILE_SCHEMA)
        .join(by_short, "short_name", "inner").drop("short_name")
    )
    D.overwrite(profile, C.P.gold_profile)

    speed = D.read_or_empty(spark, C.P.gold_speed_hour, SPEED_SCHEMA)
    weather = D.read_or_empty(spark, C.P.silver_weather_hourly, WEATHER_SCHEMA)

    cube = T.build_cube(T.reconcile(batch, speed), dim, weather).persist()
    D.overwrite(cube, C.P.gold_cube, partition_by=["event_date"])
    layers = {r["source_layer"]: r["count"] for r in cube.groupBy("source_layer").count().collect()}
    print(f"[gold] cube : lignes par chemin = {layers}", flush=True)

    D.append(T.reconciliation_report(cube), C.P.gold_recon)
    rep = spark.read.format("delta").load(C.P.gold_recon).orderBy(F.col("run_ts").desc()).first()
    print(f"[réconciliation] heures communes={rep['hours_in_both']} corr={rep['corr_net_flow']} mae={rep['mae_net_flow']}")
    cube.unpersist()
    return 0


if __name__ == "__main__":
    sys.exit(main())
