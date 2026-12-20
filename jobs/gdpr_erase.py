"""DROIT À L'EFFACEMENT (RGPD art. 17) : supprime une personne de Bronze et de Silver, puis purge physiquement les fichiers.

Usage : python jobs/gdpr_erase.py --user-id <user_id>
  1. DELETE logique dans Bronze (par user_id) et Silver (par clé pseudonymisée recalculée avec le sel) ;
  2. VACUUM 0 heure : sans cela, l'ancienne version du fichier resterait lisible par "time travel" ;
  3. trace de l'effacement conservée SANS donnée personnelle (clé pseudonymisée + date) = preuve de conformité.
Les agrégats Gold (effectif >= k) ne permettent pas d'identifier la personne et sont recalculés au prochain passage de subscribers.py.
"""
import argparse
import hashlib
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow.spark_session import get_spark


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--user-id", required=True)
    args = ap.parse_args()
    salt = os.getenv("PSEUDO_SALT", "")
    if not salt:
        print("PSEUDO_SALT manquant.")
        return 2
    spark = get_spark("bikeflow-gdpr-erase", shuffle_partitions=2)
    key = hashlib.sha256((salt + args.user_id).encode("utf-8")).hexdigest()  # = privacy.pseudonymize_key (SHA-256)

    before_b = D.read_or_none(spark, C.P.bronze_subscribers)
    n_b = 0 if before_b is None else before_b.where(F.col("user_id") == args.user_id).count()
    before_s = D.read_or_none(spark, C.P.silver_subscribers)
    n_s = 0 if before_s is None else before_s.where(F.col("user_key") == key).count()

    if n_b:
        DeltaTable.forPath(spark, C.P.bronze_subscribers).delete(F.col("user_id") == args.user_id)
        DeltaTable.forPath(spark, C.P.bronze_subscribers).vacuum(0)
    if n_s:
        DeltaTable.forPath(spark, C.P.silver_subscribers).delete(F.col("user_key") == key)
        DeltaTable.forPath(spark, C.P.silver_subscribers).vacuum(0)

    log = spark.createDataFrame(
        [(key, n_b, n_s)], "user_key string, rows_deleted_bronze long, rows_deleted_silver long"
    ).withColumn("erased_at", F.current_timestamp())
    D.append(log, C.P.gold_erasure_log)
    print(f"[rgpd] effacement : {n_b} ligne(s) Bronze, {n_s} ligne(s) Silver supprimée(s) et purgée(s). Trace enregistrée.")
    if not (n_b or n_s):
        print("Aucune donnée trouvée pour cet identifiant (déjà effacé ou inconnu).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
