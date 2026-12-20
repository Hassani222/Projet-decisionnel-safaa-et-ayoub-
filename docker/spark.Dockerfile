FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-jobs.txt /tmp/requirements-jobs.txt
RUN pip install --no-cache-dir -r /tmp/requirements-jobs.txt

# Jars Delta / Kafka / PostgreSQL copiés dans le dossier jars de PySpark (build une seule fois, ensuite hors-ligne).
COPY docker/fetch_jars.py /tmp/fetch_jars.py
RUN python /tmp/fetch_jars.py

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/bikeflow/src
WORKDIR /opt/bikeflow
