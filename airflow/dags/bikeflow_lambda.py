"""DAG BikeFlow (rôle C) : orchestre toute la chaîne batch, le ML et la publication.

La couche SPEED (Kafka -> Bronze -> Silver -> Gold) tourne en continu dans son propre conteneur ("speed") ;
Airflow la SURVEILLE (task check_speed_layer) et orchestre le reste :

  check_speed_layer -> build_station_dim -> [batch_trips, batch_weather, subscribers_rgpd]
      -> gold_serving (réconciliation batch + speed) -> train_model (MLflow) -> predict -> evaluate_predictions
      -> publish_serving (PostgreSQL pour Superset/Grafana) -> [catalog, maintenance]

Code de sortie 2 d'un job = "pas assez de données / entrée absente" : la tâche est SAUTÉE (skipped), pas en échec.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PY = "/home/airflow/venv-jobs/bin/python"
JOBS = "/opt/bikeflow/jobs"

default_args = {
    "owner": "bikeflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "trigger_rule": "none_failed",   # une tâche sautée (pas de données) ne bloque pas la suite
}


def job(task_id: str, script: str, args: str = "", skip_on_2: bool = True, env: dict | None = None) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd /opt/bikeflow && {PY} {JOBS}/{script} {args}",
        env={"PYTHONPATH": "/opt/bikeflow/src", **(env or {})},
        append_env=True,
        skip_on_exit_code=2 if skip_on_2 else None,
        execution_timeout=timedelta(hours=2),
    )


with DAG(
    dag_id="bikeflow_lambda",
    description="BikeFlow : batch + réconciliation Lambda + ML + publication",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    # Une seule tâche Spark à la fois : chaque job lance sa propre JVM (2 à 3 Go). En parallèle, avec la couche
    # speed, on dépasse la mémoire d'un poste de 16 Go ("Cannot allocate memory").
    max_active_tasks=1,
    default_args=default_args,
    tags=["bikeflow", "lambda", "mlops"],
    doc_md=__doc__,
) as dag:
    check_speed = job("check_speed_layer", "check_speed_layer.py", skip_on_2=False, env={"MAX_LAG_HOURS": "24"})
    dim_station = job("build_station_dim", "build_station_dim.py")
    trips = job("batch_trips", "batch_trips.py")
    weather = job("batch_weather", "batch_weather.py")
    rgpd = job("subscribers_rgpd", "subscribers.py")
    serving = job("gold_serving", "gold_serving.py")
    train = job("train_model", "train_model.py", "--days 7", env={"SPARK_DRIVER_MEMORY": "3g"})
    predict = job("predict", "predict.py")
    evaluate = job("evaluate_predictions", "evaluate_predictions.py")
    publish = job("publish_serving", "publish_serving.py")
    catalog = job("catalog", "catalog.py", skip_on_2=False)
    maintenance = job("maintenance", "maintenance.py", skip_on_2=False)

    check_speed >> dim_station >> [trips, weather, rgpd]
    [trips, weather] >> serving >> train >> predict >> evaluate >> publish >> [catalog, maintenance]
    rgpd >> publish
