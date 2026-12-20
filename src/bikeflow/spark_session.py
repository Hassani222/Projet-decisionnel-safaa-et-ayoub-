"""Création de la session Spark (mode local dans Docker)."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str, delta: bool = True, shuffle_partitions: int = 8) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.streaming.metricsEnabled", "false")
        # Le lac est partagé par les conteneurs Spark (root) et Airflow (uid 50000, groupe 0) : fichiers et dossiers
        # écrits accessibles en écriture au groupe, sinon les tâches Airflow échouent ("Permission denied").
        .config("spark.hadoop.fs.permissions.umask-mode", "002")
    )
    if delta:
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
            # Autorise VACUUM avec une rétention courte : nécessaire pour la démonstration du droit à l'effacement.
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
