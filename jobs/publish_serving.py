"""Publication de la couche de service : tables Gold -> PostgreSQL (lues par Superset et Grafana).

Compte utilisé : etl_writer. Les comptes de lecture (bi_reader) n'ont que SELECT (voir docker/postgres-init).
"""
import sys

from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import pg
from bikeflow.spark_session import get_spark

CUBE_COLUMNS = [
    "station_id", "hour_ts", "neighborhood", "name", "region_id", "capacity", "lat", "lon", "source_layer",
    "departures", "arrivals", "net_flow", "net_flow_batch", "net_flow_speed", "n_obs", "avg_bikes", "min_bikes",
    "max_bikes", "pct_empty", "pct_full", "temp_c", "precip_mm", "wind_kmh", "hour_of_day", "dow",
]


def main() -> int:
    spark = get_spark("bikeflow-publish", shuffle_partitions=4)
    published = []

    def publish(name: str, df) -> None:
        pg.overwrite_table(df, name)
        published.append(name)

    dim = D.read_or_none(spark, C.P.gold_dim_station)
    if dim is not None:
        publish("dim_station", dim)

    cube = D.read_or_none(spark, C.P.gold_cube)
    if cube is not None:
        last = cube.agg(F.max("event_date")).first()[0]
        recent = cube.where(F.col("event_date") >= F.date_sub(F.lit(last), 30))
        publish("station_hour_cube", recent.select(*[c for c in CUBE_COLUMNS if c in cube.columns]))
        kpi = (
            recent.where(F.col("n_obs").isNotNull())
            .groupBy("neighborhood", "hour_of_day")
            .agg(
                F.avg("pct_empty").alias("rupture_rate"),
                F.avg("pct_full").alias("saturation_rate"),
                F.avg("avg_bikes").alias("avg_bikes"),
                F.avg("net_flow").alias("avg_net_flow"),
                F.countDistinct("station_id").alias("n_stations"),
                F.count("*").alias("n_station_hours"),
            )
        )
        publish("kpi_neighborhood_hour", kpi)

    for table, path in (
        ("prediction_quality", C.P.gold_pred_quality),
        ("reconciliation_report", C.P.gold_recon),
        ("model_metrics", C.lake("gold", "model_metrics")),
    ):
        df = D.read_or_none(spark, path)
        if df is not None:
            publish(table, df)
    print("[publish] tables PostgreSQL mises à jour :", ", ".join(published) or "aucune")
    return 0


if __name__ == "__main__":
    sys.exit(main())
