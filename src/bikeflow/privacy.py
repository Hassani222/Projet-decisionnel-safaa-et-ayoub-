"""Briques RGPD : pseudonymisation, généralisation, seuil d'effectif minimal (k-anonymat), minimisation.

Fonctions pures (DataFrame -> DataFrame) : testables sans Delta.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

K_MIN = int(os.getenv("K_ANONYMITY_MIN", "5"))


def pseudonymize_key(col: str, salt: str):
    """Identifiant pseudonymisé : SHA-256(sel || identifiant). Sans le sel, on ne peut pas retrouver l'identifiant d'origine
    par simple calcul ; avec le sel on peut recalculer la clé d'une personne précise (utile pour l'effacement)."""
    if not salt:
        raise ValueError("PSEUDO_SALT est vide : refusons de pseudonymiser sans sel.")
    return F.sha2(F.concat(F.lit(salt), F.col(col)), 256)


def age_band(birth_year_col: str, ref_year: int):
    age = F.lit(ref_year) - F.col(birth_year_col)
    return (
        F.when(age < 25, "<25").when(age < 35, "25-34").when(age < 50, "35-49").when(age < 65, "50-64").otherwise("65+")
    )


def to_silver_subscribers(bronze: DataFrame, salt: str, ref_year: int) -> DataFrame:
    """Minimisation + pseudonymisation : on retire nom, prénom, e-mail et date de naissance exacte ;
    on ne garde que les personnes ayant consenti à l'analyse statistique."""
    consented = bronze.where(F.lower(F.col("consent_analytics")) == "true")
    return consented.select(
        pseudonymize_key("user_id", salt).alias("user_key"),
        age_band("birth_year", ref_year).alias("age_band"),
        F.col("home_station_short_name"),
        F.to_date("signup_date").alias("signup_date"),
        F.col("trips_last_90d").cast("int").alias("trips_last_90d"),
    )


def suppress_small_groups(df: DataFrame, count_col: str = "n_subscribers", k: int | None = None) -> DataFrame:
    """Supprime les groupes de moins de k personnes : un petit effectif permettrait de ré-identifier quelqu'un."""
    return df.where(F.col(count_col) >= (K_MIN if k is None else k))
