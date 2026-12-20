"""MACHINE LEARNING (rôle B) : prévoir le nombre de vélos par station à +30 et +60 minutes (Spark MLlib + MLflow).

Méthode :
  * features construites par bikeflow.features (identique à la prédiction) ;
  * découpage TEMPOREL : entraînement sur le passé, test sur les 20 % les plus récents, avec un trou de 60 min entre les
    deux pour qu'aucune cible d'entraînement ne recouvre la période de test (pas de fuite de données) ;
  * référence naïve ("persistance") : le nombre de vélos dans 30 min = le nombre actuel. Un modèle n'a d'intérêt
    que s'il fait mieux ;
  * suivi MLflow : paramètres, métriques, importance des variables, modèle enregistré.

Usage : python jobs/train_model.py [--days 7] [--max-rows 1000000]
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import features as Fe
from bikeflow.schemas import PROFILE_SCHEMA, WEATHER_SCHEMA
from bikeflow.spark_session import get_spark

MIN_ROWS = 2000


def build_pipeline(label: str, max_iter: int, max_depth: int) -> Pipeline:
    return Pipeline(
        stages=[
            StringIndexer(inputCol="neighborhood", outputCol="neighborhood_idx", handleInvalid="keep"),
            OneHotEncoder(inputCols=["neighborhood_idx"], outputCols=["neighborhood_ohe"], handleInvalid="keep"),
            VectorAssembler(inputCols=Fe.NUMERIC_FEATURES + ["neighborhood_ohe"], outputCol="features", handleInvalid="skip"),
            GBTRegressor(
                featuresCol="features", labelCol=label, predictionCol="prediction",
                maxIter=max_iter, maxDepth=max_depth, stepSize=0.1, subsamplingRate=0.8, seed=42,
            ),
        ]
    )


def evaluate(df, label: str, pred: str) -> dict:
    out = {}
    for m in ("rmse", "mae", "r2"):
        out[m] = RegressionEvaluator(labelCol=label, predictionCol=pred, metricName=m).evaluate(df)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7, help="fenêtre d'historique utilisée")
    ap.add_argument("--max-rows", type=int, default=1_000_000, help="échantillonnage pour tenir en mémoire")
    ap.add_argument("--max-iter", type=int, default=40)
    ap.add_argument("--max-depth", type=int, default=6)
    args = ap.parse_args()
    spark = get_spark("bikeflow-train", shuffle_partitions=8)

    status = D.read_or_none(spark, C.P.silver_status)
    dim = D.read_or_none(spark, C.P.gold_dim_station)
    if status is None or dim is None:
        print("Données manquantes (silver/station_status ou gold/dim_station). Lancez la couche speed puis build_station_dim.py.")
        return 2
    weather = D.read_or_empty(spark, C.P.silver_weather_hourly, WEATHER_SCHEMA)
    profile = D.read_or_empty(spark, C.P.gold_profile, PROFILE_SCHEMA)

    max_ts = status.agg(F.max("event_ts")).first()[0]
    window = status.where(F.col("event_ts") >= F.lit(max_ts) - F.expr(f"INTERVAL {args.days} DAYS"))
    feats = Fe.build_features(Fe.bucketize(window), dim, weather, profile, with_labels=True)
    feats = feats.withColumn("t", F.unix_timestamp("event_ts")).persist()
    n_all = feats.count()
    if n_all < MIN_ROWS:
        print(f"Pas assez de données exploitables ({n_all} lignes, minimum {MIN_ROWS}). "
              "Laissez la collecte tourner (au moins quelques heures) ou lancez le simulateur.")
        return 2

    cutoff = feats.approxQuantile("t", [0.8], 0.001)[0]
    gap = 3600
    train = feats.where(F.col("t") < cutoff - gap)
    test = feats.where(F.col("t") >= cutoff)
    n_train, n_test = train.count(), test.count()
    if n_train < MIN_ROWS // 2 or n_test < 500:
        print(f"Découpage temporel trop petit (train={n_train}, test={n_test}). Collectez plus longtemps.")
        return 2
    if n_train > args.max_rows:
        train = train.sample(False, args.max_rows / n_train, seed=42)
    if n_test > args.max_rows // 2:
        test = test.sample(False, (args.max_rows // 2) / n_test, seed=42)
    train, test = train.persist(), test.persist()
    print(f"Lignes : total={n_all} train={n_train} test={n_test}", flush=True)

    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI or f"file://{C.lake('mlruns')}")
    mlflow.set_experiment("bikeflow-availability")
    trained_at = datetime.now(timezone.utc).replace(tzinfo=None)
    metrics_rows = []

    with mlflow.start_run(run_name=f"train-{trained_at:%Y%m%d-%H%M}") as parent:
        mlflow.log_params(
            {"days": args.days, "n_all": n_all, "n_train": n_train, "n_test": n_test, "max_iter": args.max_iter,
             "max_depth": args.max_depth, "split": "temporal 80/20 + gap 60min", "bucket_s": Fe.BUCKET_SECONDS,
             "features": ",".join(Fe.NUMERIC_FEATURES + Fe.CATEGORICAL_FEATURES)}
        )
        for horizon in Fe.HORIZONS:
            label = f"y{horizon}"
            with mlflow.start_run(run_name=f"h{horizon}", nested=True) as run:
                model = build_pipeline(label, args.max_iter, args.max_depth).fit(train)
                pred = model.transform(test)
                m = evaluate(pred, label, "prediction")
                base = evaluate(test.withColumn("baseline", F.col("bikes").cast("double")), label, "baseline")
                skill = 1 - m["rmse"] / base["rmse"] if base["rmse"] else float("nan")

                gbt = model.stages[-1]
                imp = list(gbt.featureImportances.toArray())
                n_num = len(Fe.NUMERIC_FEATURES)
                importances = {n: float(v) for n, v in zip(Fe.NUMERIC_FEATURES, imp[:n_num])}
                importances["neighborhood(one-hot)"] = float(sum(imp[n_num:]))

                mlflow.log_params({"horizon_min": horizon})
                mlflow.log_metrics(
                    {"rmse": m["rmse"], "mae": m["mae"], "r2": m["r2"], "baseline_rmse": base["rmse"],
                     "baseline_mae": base["mae"], "skill_vs_persistence": skill}
                )
                mlflow.log_dict(dict(sorted(importances.items(), key=lambda kv: -kv[1])), "feature_importances.json")
                try:
                    mlflow.spark.log_model(model, artifact_path="model", registered_model_name=f"bikeflow_h{horizon}")
                except Exception as exc:  # noqa: BLE001 - le suivi ne doit pas empêcher de sauvegarder le modèle
                    print(f"[attention] enregistrement MLflow du modèle impossible : {str(exc)[:200]}")
                path = f"{C.P.model_dir}/h{horizon}"
                model.write().overwrite().save(path)
                with open(f"{path}/_meta.json", "w", encoding="utf-8") as fh:
                    json.dump({"trained_at": str(trained_at), "mlflow_run_id": run.info.run_id, **m, "baseline_rmse": base["rmse"]}, fh)
                print(f"h+{horizon} min : RMSE={m['rmse']:.3f} MAE={m['mae']:.3f} | persistance RMSE={base['rmse']:.3f} "
                      f"MAE={base['mae']:.3f} | gain={skill:.1%}", flush=True)
                metrics_rows.append(
                    (trained_at, horizon, m["rmse"], m["mae"], m["r2"], base["rmse"], base["mae"], skill, n_train, n_test, run.info.run_id)
                )
        print("MLflow run :", parent.info.run_id)

    schema = ("trained_at timestamp, horizon_min int, rmse double, mae double, r2 double, baseline_rmse double, "
              "baseline_mae double, skill_vs_persistence double, n_train long, n_test long, mlflow_run_id string")
    D.append(spark.createDataFrame(metrics_rows, schema), C.lake("gold", "model_metrics"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
