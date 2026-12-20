"""Suivi de la qualité des prévisions en production : on compare chaque prévision passée à ce qui s'est réellement produit.

Indicateur de décision : "erreur de prévision par quartier et par tranche horaire" (+ comparaison à la persistance).
"""
import sys

from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import features as Fe
from bikeflow import pg
from bikeflow.spark_session import get_spark


def main() -> int:
    spark = get_spark("bikeflow-eval-predictions", shuffle_partitions=4)
    preds = D.read_or_none(spark, C.P.gold_predictions)
    status = D.read_or_none(spark, C.P.silver_status)
    if preds is None or status is None:
        print("Pas encore de prévisions à évaluer.")
        return 0
    actual = Fe.bucketize(status).select("station_id", "bucket", F.col("bikes").alias("actual"))
    base = preds.withColumn("bucket", (F.unix_timestamp("as_of_ts") / Fe.BUCKET_SECONDS).cast("long"))
    parts = []
    for h, k in Fe.HORIZONS.items():
        j = (
            base.select("station_id", "neighborhood", "as_of_ts", "bikes_now", "bucket", F.col(f"pred_bikes_{h}").alias("pred"))
            .withColumn("target_bucket", F.col("bucket") + k)
            .join(actual.withColumnRenamed("bucket", "target_bucket"), ["station_id", "target_bucket"], "inner")
            .withColumn("horizon_min", F.lit(h))
            .withColumn("hour_of_day", F.hour("as_of_ts"))
            .withColumn("err", F.abs(F.col("pred") - F.col("actual")))
            .withColumn("err_base", F.abs(F.col("bikes_now") - F.col("actual")))
        )
        parts.append(j)
    allj = parts[0]
    for p in parts[1:]:
        allj = allj.unionByName(p)

    def agg(df):
        return df.agg(
            F.count("*").alias("n"), F.avg("err").alias("mae"), F.avg("err_base").alias("mae_persistence"),
            F.sqrt(F.avg(F.col("err") ** 2)).alias("rmse"),
        )

    by_zone = agg(allj.groupBy("horizon_min", "neighborhood", "hour_of_day"))
    overall = agg(allj.groupBy("horizon_min")).withColumn("neighborhood", F.lit("TOUS")).withColumn("hour_of_day", F.lit(-1))
    out = by_zone.unionByName(overall.select(*by_zone.columns)).withColumn("evaluated_at", F.current_timestamp())
    D.overwrite(out, C.P.gold_pred_quality)
    pg.safe(pg.overwrite_table, out, "prediction_quality")
    for r in overall.collect():
        print(f"[évaluation] h+{r['horizon_min']} min : MAE={r['mae']:.3f} (persistance {r['mae_persistence']:.3f}) sur {r['n']} prévisions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
