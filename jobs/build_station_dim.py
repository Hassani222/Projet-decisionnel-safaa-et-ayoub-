"""Gold : dimension station (nom, capacité, position, quartier). Lit le Silver alimenté par Kafka.

Quartier : GeoJSON optionnel dans data/reference/neighborhoods.geojson, sinon grille de ~2 km (voir geo.py).
"""
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow.geo import assign_neighborhoods
from bikeflow.spark_session import get_spark

GEOJSON = os.getenv("NEIGHBORHOODS_GEOJSON", "/opt/bikeflow/data/reference/neighborhoods.geojson")


def main() -> int:
    spark = get_spark("bikeflow-dim-station")
    info = D.read_or_none(spark, C.P.silver_info)
    if info is None:
        print("Silver station_information absent : démarrez la couche speed (collecteur ou simulateur) d'abord.")
        return 2
    w = Window.partitionBy("station_id").orderBy(F.col("updated_ts").desc())
    latest = info.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "source")
    pdf = latest.toPandas()
    pdf["neighborhood"] = assign_neighborhoods(pdf["lat"].tolist(), pdf["lon"].tolist(), GEOJSON)
    dim = spark.createDataFrame(pdf).dropDuplicates(["station_id"])
    D.overwrite(dim, C.P.gold_dim_station)
    n_zero = dim.where("capacity is null or capacity <= 0").count()
    print(f"[gold] dim_station : {dim.count()} stations, {dim.select('neighborhood').distinct().count()} quartiers, "
          f"{n_zero} sans capacité (exclues du ML)", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
