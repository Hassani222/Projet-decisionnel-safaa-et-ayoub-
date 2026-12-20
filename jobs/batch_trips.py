"""COUCHE BATCH (rôle A) : fichiers CSV de trajets -> Bronze -> Silver (Great Expectations) -> Gold (flux horaires).

Rejouable sans risque : un fichier déjà ingéré n'est pas relu (Bronze) et un trajet déjà présent n'est pas dupliqué (Silver).
Usage : python jobs/batch_trips.py [--input data/trips]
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
    ap.add_argument("--input", default="/opt/bikeflow/data/trips")
    args = ap.parse_args()
    spark = get_spark("bikeflow-batch-trips")

    # ------------------------------------------------------------------ BRONZE : brut, tel que reçu
    try:
        raw = (
            spark.read.option("header", True).option("inferSchema", False)
            .option("recursiveFileLookup", "true").option("pathGlobFilter", "*.csv")
            .csv(args.input)
        )
    except AnalysisException:
        print(f"Aucun CSV de trajets dans {args.input}. Lancez scripts/download_trips.py ou scripts/generate_sample_data.py.")
        return 2
    bronze = (
        raw.withColumn("source_file", F.input_file_name())
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source", F.lit("citibike_tripdata"))
    )
    existing = D.read_or_none(spark, C.P.bronze_trips)
    if existing is not None:
        bronze = bronze.join(existing.select("source_file").distinct(), "source_file", "left_anti")
    n_new = bronze.count()
    if n_new:
        D.append(bronze, C.P.bronze_trips)
    print(f"[bronze] {n_new} lignes nouvelles", flush=True)

    # ------------------------------------------------------------------ SILVER : typé, contrôlé, dédupliqué
    bronze_all = spark.read.format("delta").load(C.P.bronze_trips)
    parsed = T.parse_trips(bronze_all.drop("source_file", "ingestion_ts", "source"))
    silver_old = D.read_or_none(spark, C.P.silver_trips)
    if silver_old is not None:
        parsed = parsed.join(silver_old.select("ride_id"), "ride_id", "left_anti")
    # Idempotence : un trajet déjà mis en quarantaine n'est ni re-contrôlé ni re-versé à chaque exécution.
    quarantined_old = D.read_or_none(spark, C.P.quarantine_trips)
    if quarantined_old is not None:
        parsed = parsed.join(quarantined_old.select("ride_id").distinct(), "ride_id", "left_anti")
    parsed = parsed.dropDuplicates(["ride_id"]).persist()
    n_parsed = parsed.count()
    if n_parsed:
        rows = Q.validate_gx(parsed, Q.TRIP_RULES, "trips", 0)
        qdf = Q.to_df(spark, rows)
        D.append(qdf, C.P.gold_quality)
        pg.safe(pg.append_table, qdf, "quality_results")
        for r in rows:
            print(f"[qualité] {r['rule']:<24} succès={r['success']} anomalies={r['unexpected_count']}/{r['element_count']}")
        valid, invalid = Q.split(parsed, Q.TRIP_RULES)
        n_bad = invalid.count()
        if n_bad:
            D.append(invalid.withColumn("quarantined_at", F.current_timestamp()), C.P.quarantine_trips)
        D.upsert(spark, valid, C.P.silver_trips, keys=["ride_id", "started_date"], partition_by=["started_date"])
        print(f"[silver] {n_parsed - n_bad} trajets valides, {n_bad} en quarantaine", flush=True)
    parsed.unpersist()

    # ------------------------------------------------------------------ GOLD : recalcul complet (c'est le principe du batch)
    silver = spark.read.format("delta").load(C.P.silver_trips)
    flows = T.hourly_flows(silver)
    D.overwrite(flows, C.P.gold_batch_flows)
    D.overwrite(T.flow_profile(spark.read.format("delta").load(C.P.gold_batch_flows)), C.P.gold_batch_profile)
    print("[gold] flux horaires et profils recalculés", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
