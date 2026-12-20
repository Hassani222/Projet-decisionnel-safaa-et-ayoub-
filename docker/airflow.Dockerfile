FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*

USER airflow
# Les jobs tournent dans un virtualenv séparé : pas de conflit de versions avec Airflow.
COPY requirements-jobs.txt /tmp/requirements-jobs.txt
RUN python -m venv /home/airflow/venv-jobs \
    && /home/airflow/venv-jobs/bin/pip install --no-cache-dir -r /tmp/requirements-jobs.txt
COPY docker/fetch_jars.py /tmp/fetch_jars.py
RUN /home/airflow/venv-jobs/bin/python /tmp/fetch_jars.py
