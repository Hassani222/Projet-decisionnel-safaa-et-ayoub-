"""Petits utilitaires Delta Lake : lecture tolérante, écriture idempotente (MERGE)."""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def table_exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read_or_none(spark: SparkSession, path: str) -> DataFrame | None:
    return spark.read.format("delta").load(path) if table_exists(spark, path) else None


def read_or_empty(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    df = read_or_none(spark, path)
    return df if df is not None else spark.createDataFrame([], schema)


def append(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    w = df.write.format("delta").mode("append").option("mergeSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(path)


def overwrite(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(path)


def upsert(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    keys: list[str],
    update: bool = False,
    update_condition: str | None = None,
    partition_by: list[str] | None = None,
) -> None:
    """MERGE idempotent : rejouer le même lot ne crée pas de doublon.

    update=False : on n'insère que les clés nouvelles (déduplication).
    update=True  : on met à jour les clés existantes (éventuellement sous condition "s.x > t.x").
    """
    if not table_exists(spark, path):
        w = df.write.format("delta").mode("overwrite")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    merge = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
    if update:
        merge = merge.whenMatchedUpdateAll(condition=update_condition)
    merge.whenNotMatchedInsertAll().execute()
