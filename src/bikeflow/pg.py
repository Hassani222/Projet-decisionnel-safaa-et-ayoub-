"""Publication vers PostgreSQL (couche de service de l'architecture Lambda) : lue par Superset et Grafana."""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from bikeflow import config as C

log = logging.getLogger("bikeflow.pg")


def _writer(df: DataFrame, table: str):
    return (
        df.write.format("jdbc")
        .option("url", C.PG_URL)
        .option("dbtable", table)
        .option("user", C.PG_USER)
        .option("password", C.PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
    )


def overwrite_table(df: DataFrame, table: str) -> None:
    """Remplace le contenu en gardant la table (et donc ses droits de lecture)."""
    _writer(df, table).option("truncate", "true").mode("overwrite").save()


def swap_table(df: DataFrame, table: str) -> None:
    """Remplace le contenu en une seule transaction PostgreSQL.

    `overwrite_table` vide la table (TRUNCATE) puis la remplit : entre les deux, Superset ou Grafana peuvent lire
    une table vide ou à moitié remplie (et Superset garde ce résultat en cache). Ici, Spark écrit d'abord une table
    de transit, puis DELETE + INSERT ... SELECT sont validés ensemble : les lecteurs voient l'ancien contenu
    jusqu'au COMMIT, puis le nouveau, jamais un état intermédiaire.
    """
    import psycopg2  # présent dans l'image Spark (requirements-jobs.txt)

    stage = f"{table}__stage"
    _writer(df, stage).option("truncate", "true").mode("overwrite").save()
    cols = ", ".join('"' + c.replace('"', '""') + '"' for c in df.columns)
    conn = psycopg2.connect(host=C.PG_HOST, dbname=C.PG_DB, user=C.PG_USER, password=C.PG_PASSWORD, connect_timeout=10)
    try:
        with conn, conn.cursor() as cur:   # "with conn" : COMMIT si tout passe, ROLLBACK sinon
            cur.execute(f"CREATE TABLE IF NOT EXISTS {table} (LIKE {stage})")
            cur.execute(f"DELETE FROM {table}")
            cur.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {stage}")
    finally:
        conn.close()


def append_table(df: DataFrame, table: str) -> None:
    _writer(df, table).mode("append").save()


def safe(fn, *args, **kwargs) -> bool:
    """Exécute une publication Postgres sans jamais faire tomber le streaming si la base est indisponible."""
    try:
        fn(*args, **kwargs)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Publication PostgreSQL ignorée : %s", str(exc)[:300])
        return False
