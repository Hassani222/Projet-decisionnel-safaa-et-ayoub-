from datetime import datetime, timedelta

from bikeflow import features as Fe


def status_df(spark, series, start=datetime(2024, 5, 6, 8, 0)):
    """series = {station: [bikes à t0, t0+5min, ...]}"""
    rows = []
    for sid, vals in series.items():
        for i, b in enumerate(vals):
            rows.append((sid, start + timedelta(minutes=5 * i), b, 20 - b))
    return spark.createDataFrame(rows, "station_id string, event_ts timestamp, bikes int, docks int")


def dim_df(spark):
    return spark.createDataFrame(
        [("s1", 20, "n1"), ("s0", 0, "n1")], "station_id string, capacity long, neighborhood string"
    )


def weather_df(spark):
    return spark.createDataFrame(
        [(datetime(2024, 5, 6, 8), 12.0, 0.0, 5.0), (datetime(2024, 5, 6, 9), 13.0, 1.0, 6.0)],
        "hour_ts timestamp, temp_c double, precip_mm double, wind_kmh double",
    )


def test_labels_and_lags_are_exactly_shifted_in_time(spark):
    vals = list(range(30))  # bikes = index du pas de 5 min : facile à vérifier
    base = Fe.bucketize(status_df(spark, {"s1": vals}))
    out = Fe.build_features(base, dim_df(spark), weather_df(spark), None, with_labels=True)
    rows = {int(r["bikes"]): r for r in out.collect()}
    r = rows[15]
    assert r["bikes_lag1"] == 14 and r["bikes_lag3"] == 12 and r["bikes_lag6"] == 9 and r["bikes_lag12"] == 3
    assert r["y30"] == 21 and r["y60"] == 27
    assert r["delta_5"] == 1.0 and r["delta_30"] == 6.0
    assert abs(r["bikes_ratio"] - 0.75) < 1e-9
    # Pas assez d'historique (lag 60 min) ou de futur (+60 min) : lignes exclues
    assert min(rows) == 12 and max(rows) == 17
    assert out.where("station_id = 's0'").count() == 0  # capacité 0 : station exclue


def test_gap_in_observations_does_not_shift_time(spark):
    vals = list(range(30))
    df = status_df(spark, {"s1": vals}).where("bikes != 14")  # relevé manquant à t = 70 min
    out = Fe.build_features(Fe.bucketize(df), dim_df(spark), weather_df(spark), None, with_labels=True)
    bikes = {int(r["bikes"]) for r in out.collect()}
    assert 15 not in bikes   # son lag de 5 min (14) n'existe pas -> exclu, pas de faux décalage


def test_scoring_mode_needs_no_labels(spark):
    base = Fe.bucketize(status_df(spark, {"s1": list(range(14))}))
    out = Fe.build_features(base, dim_df(spark), weather_df(spark), None, with_labels=False)
    assert "y30" not in out.columns
    assert max(int(r["bikes"]) for r in out.collect()) == 13
