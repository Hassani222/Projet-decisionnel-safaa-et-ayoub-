#!/bin/bash
# Exécuté une seule fois, à la première création du volume Postgres.
# Crée les bases et les comptes avec le moindre privilège :
#   etl_writer  : écrit dans "serving"      (jobs Spark)
#   bi_reader   : lecture seule sur "serving" (Superset, Grafana)
set -e

psql -v ON_ERROR_STOP=1 --username postgres <<EOSQL
CREATE ROLE airflow  LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE mlflow   LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
CREATE ROLE superset LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
CREATE ROLE etl_writer LOGIN PASSWORD '${ETL_PASSWORD}';
CREATE ROLE bi_reader  LOGIN PASSWORD '${BI_PASSWORD}';

CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE mlflow   OWNER mlflow;
CREATE DATABASE superset OWNER superset;
CREATE DATABASE serving  OWNER etl_writer;
EOSQL

psql -v ON_ERROR_STOP=1 --username postgres --dbname serving <<EOSQL
REVOKE ALL ON DATABASE serving FROM PUBLIC;
GRANT CONNECT ON DATABASE serving TO etl_writer, bi_reader;
GRANT USAGE ON SCHEMA public TO bi_reader;
GRANT ALL ON SCHEMA public TO etl_writer;
-- toute table créée par etl_writer est automatiquement lisible par bi_reader (et seulement lisible)
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA public GRANT SELECT ON TABLES TO bi_reader;
EOSQL
