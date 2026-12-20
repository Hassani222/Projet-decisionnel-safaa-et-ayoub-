"""Contrôle qualité à l'entrée de la couche Silver : Great Expectations + mise en quarantaine.

Principe : chaque règle est décrite UNE seule fois (classe Rule) et sert à deux choses :
  1. validate_gx()  : exécute la règle avec Great Expectations -> rapport qualité (taux d'échec par règle) ;
  2. split()        : sépare les lignes valides des lignes rejetées (quarantaine) avec la même logique.
Ainsi le rapport Great Expectations et le filtrage ne peuvent pas diverger.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType, TimestampType


@dataclass(frozen=True)
class Rule:
    name: str
    kind: str  # not_null | between | in_set
    column: str
    min: float | None = None
    max: float | None = None
    values: tuple = ()

    def expr(self):
        c = F.col(self.column)
        if self.kind == "not_null":
            return c.isNotNull()
        if self.kind == "between":  # comme Great Expectations : les nuls sont ignorés (voir not_null)
            return c.isNull() | ((c >= F.lit(self.min)) & (c <= F.lit(self.max)))
        if self.kind == "in_set":
            return c.isNull() | c.isin(list(self.values))
        raise ValueError(f"Type de règle inconnu : {self.kind}")

    def apply_gx(self, ds):
        if self.kind == "not_null":
            return ds.expect_column_values_to_not_be_null(self.column)
        if self.kind == "between":
            return ds.expect_column_values_to_be_between(self.column, min_value=self.min, max_value=self.max)
        if self.kind == "in_set":
            return ds.expect_column_values_to_be_in_set(self.column, value_set=list(self.values))
        raise ValueError(f"Type de règle inconnu : {self.kind}")


# ----------------------------------------------------------------------------- jeux de règles
STATUS_RULES = [
    Rule("station_id_renseigne", "not_null", "station_id"),
    Rule("horodatage_renseigne", "not_null", "event_ts"),
    Rule("velos_renseigne", "not_null", "num_bikes_available"),
    Rule("velos_plausible", "between", "num_bikes_available", 0, 200),
    Rule("bornes_plausible", "between", "num_docks_available", 0, 200),
]
INFO_RULES = [
    Rule("station_id_renseigne", "not_null", "station_id"),
    Rule("latitude_plausible", "between", "lat", -90, 90),
    Rule("longitude_plausible", "between", "lon", -180, 180),
    Rule("capacite_plausible", "between", "capacity", 0, 300),
]
WEATHER_RULES = [
    Rule("horodatage_renseigne", "not_null", "observed_ts"),
    Rule("temperature_plausible", "between", "temperature_c", -50, 60),
    Rule("pluie_plausible", "between", "precipitation_mm", 0, 500),
    Rule("vent_plausible", "between", "wind_kmh", 0, 300),
]
TRIP_RULES = [
    Rule("ride_id_renseigne", "not_null", "ride_id"),
    Rule("debut_renseigne", "not_null", "started_at"),
    Rule("fin_renseignee", "not_null", "ended_at"),
    Rule("duree_plausible", "between", "duration_s", 60, 86400),
]
SUBSCRIBER_RULES = [
    Rule("user_id_renseigne", "not_null", "user_id"),
    Rule("annee_naissance_plausible", "between", "birth_year", 1900, 2015),
]

QUALITY_SCHEMA = StructType(
    [
        StructField("run_ts", TimestampType()),
        StructField("dataset", StringType()),
        StructField("batch_id", LongType()),
        StructField("rule", StringType()),
        StructField("column", StringType()),
        StructField("success", BooleanType()),
        StructField("element_count", LongType()),
        StructField("unexpected_count", LongType()),
    ]
)


def split(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """(lignes valides, lignes rejetées avec la liste des règles violées)."""
    checks = [F.coalesce(r.expr(), F.lit(False)) for r in rules]
    ok = reduce(lambda a, b: a & b, checks)
    failed = F.concat_ws(",", *[F.when(~chk, F.lit(r.name)) for chk, r in zip(checks, rules)])
    return df.filter(ok), df.filter(~ok).withColumn("rejected_rules", failed)


def validate_gx(df: DataFrame, rules: list[Rule], dataset: str, batch_id: int = 0) -> list[dict]:
    """Exécute les règles avec Great Expectations (API Spark) et renvoie une ligne par règle."""
    from great_expectations.dataset import SparkDFDataset  # import tardif : GX est lourd à charger

    ds = SparkDFDataset(df)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for r in rules:
        res = r.apply_gx(ds)
        info = res["result"] or {}
        rows.append(
            {
                "run_ts": now,
                "dataset": dataset,
                "batch_id": int(batch_id),
                "rule": r.name,
                "column": r.column,
                "success": bool(res["success"]),
                "element_count": int(info.get("element_count", 0) or 0),
                "unexpected_count": int(info.get("unexpected_count", 0) or 0),
            }
        )
    return rows


def to_df(spark: SparkSession, rows: list[dict]) -> DataFrame:
    data = [
        (
            r["run_ts"], r["dataset"], r["batch_id"], r["rule"], r["column"],
            r["success"], r["element_count"], r["unexpected_count"],
        )
        for r in rows
    ]
    return spark.createDataFrame(data, QUALITY_SCHEMA)
