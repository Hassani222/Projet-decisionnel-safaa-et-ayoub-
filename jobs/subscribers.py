"""GOUVERNANCE / RGPD (rôle C) : abonnés synthétiques -> Bronze (données personnelles, accès restreint) -> Silver (pseudonymisé)
-> Gold (agrégats par quartier avec seuil d'effectif minimal).

Usage : python jobs/subscribers.py [--input data/subscribers/subscribers.csv]
Nécessite PSEUDO_SALT (voir .env).
"""
import argparse
import os
import sys
from datetime import datetime

from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import pg
from bikeflow import privacy as PV
from bikeflow import quality as Q
from bikeflow.spark_session import get_spark


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="/opt/bikeflow/data/subscribers")
    args = ap.parse_args()
    salt = os.getenv("PSEUDO_SALT", "")
    if not salt:
        print("PSEUDO_SALT manquant : définissez-le dans .env (jamais dans le code).")
        return 2
    spark = get_spark("bikeflow-subscribers", shuffle_partitions=4)
    try:
        raw = spark.read.option("header", True).csv(args.input)
    except AnalysisException:
        print("Aucun fichier d'abonnés : lancez scripts/generate_subscribers.py")
        return 2

    # Bronze : brut (contient des données personnelles -> table à accès restreint, durée de conservation courte)
    bronze = raw.withColumn("ingestion_ts", F.current_timestamp()).withColumn("source", F.lit("synthetic"))
    D.overwrite(bronze, C.P.bronze_subscribers)

    # Contrôle qualité à l'entrée du Silver
    typed = raw.withColumn("birth_year", F.col("birth_year").cast("int"))
    rows = Q.validate_gx(typed, Q.SUBSCRIBER_RULES, "subscribers", 0)
    D.append(Q.to_df(spark, rows), C.P.gold_quality)
    valid, _ = Q.split(typed, Q.SUBSCRIBER_RULES)

    # Silver : minimisation + pseudonymisation
    silver = PV.to_silver_subscribers(valid, salt, datetime.now().year)
    D.overwrite(silver, C.P.silver_subscribers)

    # Gold : agrégat par quartier, groupes < k supprimés
    dim = D.read_or_none(spark, C.P.gold_dim_station)
    if dim is None:
        print("gold/dim_station absent : agrégat par quartier non calculé (lancez build_station_dim.py puis relancez).")
        return 0
    usage = (
        silver.join(dim.select("short_name", "neighborhood").dropDuplicates(["short_name"]),
                    silver.home_station_short_name == dim.short_name, "inner")
        .groupBy("neighborhood", "age_band")
        .agg(F.count("*").alias("n_subscribers"), F.avg("trips_last_90d").alias("avg_trips_90d"))
    )
    safe = PV.suppress_small_groups(usage)
    D.overwrite(safe, C.P.gold_subscriber_usage)
    pg.safe(pg.overwrite_table, safe, "subscriber_usage_by_neighborhood")
    print(f"[rgpd] silver={silver.count()} abonnés pseudonymisés ; gold={safe.count()} groupes publiés "
          f"({usage.count() - safe.count()} supprimés car effectif < {PV.K_MIN})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
