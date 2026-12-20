import json
from datetime import datetime

from pyspark.sql import functions as F

from bikeflow import quality as Q
from bikeflow import transforms as T

T0 = 1_700_000_000 // 3600 * 3600  # début d'heure pile


def raw_rows(spark, payloads, topic="gbfs.station_status"):
    rows = [
        (topic, 0, i, datetime(2024, 1, 1), datetime(2024, 1, 1), p if isinstance(p, str) else json.dumps(p))
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(rows, "topic string, partition int, offset long, kafka_ts timestamp, ingestion_ts timestamp, value string")


def status(sid, bikes, docks, ts, **kw):
    d = {
        "station_id": sid, "num_bikes_available": bikes, "num_docks_available": docks, "num_ebikes_available": 0,
        "is_installed": 1, "is_renting": True, "is_returning": "1", "feed_last_updated": ts, "source": "test",
    }
    d.update(kw)
    return d


def test_parse_status_handles_flags_and_bad_json(spark):
    df = T.parse_status(raw_rows(spark, [status("a", 3, 7, T0), "{pas du json", status("b", 1, 1, T0, is_renting=False)]))
    rows = {r["station_id"]: r for r in df.collect() if r["station_id"]}
    assert rows["a"]["is_renting"] == 1 and rows["a"]["is_returning"] == 1
    assert rows["b"]["is_renting"] == 0
    assert df.count() == 3  # le JSON cassé est conservé (colonnes nulles) pour être mis en quarantaine


def test_parse_handles_kafka_connect_envelope(spark):
    """Kafka Connect (Castorm) enveloppe l'objet GBFS brut : {"key","value":"<json>","timestamp"}."""
    gbfs = {"station_id": "abc", "num_bikes_available": 7, "num_docks_available": 3, "is_installed": 1,
            "is_renting": 1, "is_returning": 1, "last_reported": T0 + 60}   # pas de feed_last_updated
    envelope = {"key": "abc", "value": json.dumps(gbfs), "timestamp": T0 + 60}
    df = T.parse_status(raw_rows(spark, [envelope, status("direct", 2, 8, T0)]))
    rows = {r["station_id"]: r for r in df.collect()}
    assert rows["abc"]["num_bikes_available"] == 7
    assert rows["abc"]["event_ts"] == datetime(2024, 1, 1)   # heure du message Kafka = interrogation (pas last_reported)
    assert rows["direct"]["num_bikes_available"] == 2                       # format collecteur inchangé
    valid, invalid = Q.split(df, Q.STATUS_RULES)
    assert valid.count() == 2 and invalid.count() == 0

    info = {"key": "abc", "value": json.dumps({"station_id": "abc", "short_name": "6560.01", "name": "X",
                                               "lat": 40.7, "lon": -74.0, "capacity": 20, "region_id": "71"})}
    pinfo = T.parse_info(raw_rows(spark, [info], topic="gbfs.station_information")).first()
    assert pinfo["short_name"] == "6560.01" and pinfo["updated_ts"] is not None


def test_connect_event_ts_uses_kafka_time_unless_broken(spark):
    """kafka_ts = instant de l'interrogation par Connect ; s'il vaut 1970 (ancien réglage), repli sur l'ingestion."""
    gbfs = json.dumps({"station_id": "s", "num_bikes_available": 3, "num_docks_available": 7, "last_reported": T0})
    env = json.dumps({"key": "s", "value": gbfs})
    rows = [
        ("gbfs.station_status", 0, 0, datetime(2026, 12, 19, 10, 5), datetime(2026, 12, 19, 12, 0), env),
        ("gbfs.station_status", 0, 1, datetime(1970, 1, 21, 19, 20), datetime(2026, 12, 19, 12, 0), env),
    ]
    raw = spark.createDataFrame(rows, "topic string, partition int, offset long, kafka_ts timestamp, ingestion_ts timestamp, value string")
    got = sorted(r["event_ts"] for r in T.parse_status(raw).collect())
    assert got == [datetime(2026, 12, 19, 10, 5), datetime(2026, 12, 19, 12, 0)]


def test_quality_split_and_gx_report_agree(spark):
    payloads = [
        status("ok1", 5, 10, T0), status("ok2", 0, 15, T0),
        status("neg", -3, 5, T0), status(None, 4, 4, T0), status("aberrant", 999, 1, T0),
    ]
    parsed = T.parse_status(raw_rows(spark, payloads))
    valid, invalid = Q.split(parsed, Q.STATUS_RULES)
    assert sorted(r["station_id"] for r in valid.collect()) == ["ok1", "ok2"]
    assert invalid.count() == 3
    assert "velos_plausible" in invalid.where("station_id = 'neg'").first()["rejected_rules"]
    assert "station_id_renseigne" in invalid.where("station_id is null").first()["rejected_rules"]

    report = {r["rule"]: r for r in Q.validate_gx(parsed, Q.STATUS_RULES, "station_status")}
    assert report["velos_plausible"]["unexpected_count"] == 2   # -3 et 999
    assert report["station_id_renseigne"]["unexpected_count"] == 1
    assert report["velos_plausible"]["success"] is False
    assert report["horodatage_renseigne"]["success"] is True


def test_hourly_aggregate_and_net_flow(spark):
    payloads = [status("s", b, 20 - b, T0 + i * 300) for i, b in enumerate([10, 8, 0, 0, 3])]
    silver = T.to_silver_status(T.parse_status(raw_rows(spark, payloads)))
    agg = T.aggregate_status_hourly(silver).collect()
    assert len(agg) == 1
    a = agg[0]
    assert a["n_obs"] == 5 and a["min_bikes"] == 0 and a["max_bikes"] == 10
    assert a["bikes_first"] == 10 and a["bikes_last"] == 3 and a["net_flow_speed"] == -7.0
    assert abs(a["pct_empty"] - 0.4) < 1e-9


def test_silver_status_deduplicates(spark):
    payloads = [status("s", 4, 6, T0), status("s", 4, 6, T0), status("s", 5, 5, T0 + 300)]
    assert T.to_silver_status(T.parse_status(raw_rows(spark, payloads))).count() == 2


def trips_df(spark, rows):
    cols = "ride_id string, rideable_type string, started_at string, ended_at string, start_station_id string, end_station_id string, member_casual string"
    return spark.createDataFrame(rows, cols)


def test_trips_parse_quality_and_flows(spark):
    rows = [
        ("r1", "classic_bike", "2024-05-01 08:05:00", "2024-05-01 08:20:00", "A", "B", "member"),
        ("r2", "classic_bike", "2024-05-01 08:10:00", "2024-05-01 08:50:00", "A", "B", "casual"),
        ("r3", "electric_bike", "2024-05-01 09:01:00", "2024-05-01 09:10:00", "B", "A", "member"),
        ("bad1", "classic_bike", "2024-05-01 10:00:00", "2024-05-01 10:00:20", "A", "B", "member"),   # 20 s : rejeté
        ("r5", "electric_bike", "2024-05-01 10:00:00", "2024-05-01 10:30:00", "", "A", "member"),      # départ hors station
    ]
    parsed = T.parse_trips(trips_df(spark, rows))
    valid, invalid = Q.split(parsed, Q.TRIP_RULES)
    assert invalid.count() == 1 and invalid.first()["ride_id"] == "bad1"
    flows = {(r["short_name"], r["hour_ts"].hour): r for r in T.hourly_flows(valid).collect()}
    assert flows[("A", 8)]["departures"] == 2 and flows[("A", 8)]["arrivals"] == 0
    assert flows[("B", 8)]["arrivals"] == 2 and flows[("B", 8)]["net_flow_batch"] == 2.0
    assert flows[("A", 10)]["arrivals"] == 1  # arrivée comptée même si le départ est hors station
    assert ("", 10) not in flows


def test_trips_missing_column_gives_clear_error(spark):
    import pytest

    df = spark.createDataFrame([("x", "y")], "foo string, bar string")
    with pytest.raises(ValueError, match="Colonnes manquantes"):
        T.parse_trips(df)


def test_reconcile_labels_layers_and_prefers_batch(spark):
    h = datetime(2024, 5, 1, 8)
    h2 = datetime(2024, 5, 1, 9)
    h3 = datetime(2024, 5, 1, 10)
    batch = spark.createDataFrame(
        [("s", h, 5, 1, -4.0), ("s", h2, 2, 2, 0.0)], "station_id string, hour_ts timestamp, departures long, arrivals long, net_flow_batch double"
    )
    speed = spark.createDataFrame(
        [("s", h, 12, -3.0, 0.5), ("s", h3, 12, 2.0, 0.0)], "station_id string, hour_ts timestamp, n_obs long, net_flow_speed double, pct_empty double"
    )
    out = {r["hour_ts"].hour: r for r in T.reconcile(batch, speed).collect()}
    assert out[8]["source_layer"] == "both" and out[8]["net_flow"] == -4.0  # le batch fait foi
    assert out[9]["source_layer"] == "batch"
    assert out[10]["source_layer"] == "speed" and out[10]["net_flow"] == 2.0
    rep = T.reconciliation_report(
        T.build_cube(
            T.reconcile(batch, speed),
            spark.createDataFrame([("s", "S", "n1", "1", 20, 40.0, -73.0)], "station_id string, name string, neighborhood string, region_id string, capacity long, lat double, lon double"),
            spark.createDataFrame([(h, 10.0, 0.0, 5.0)], "hour_ts timestamp, temp_c double, precip_mm double, wind_kmh double"),
        )
    ).first()
    assert rep["hours_in_both"] == 1
    assert abs(rep["mae_net_flow"] - 1.0) < 1e-9


def test_weather_hourly_average(spark):
    obs = spark.createDataFrame(
        [(datetime(2024, 5, 1, 8, 0), 10.0, 0.0, 4.0, "x"), (datetime(2024, 5, 1, 8, 30), 14.0, 2.0, 6.0, "x")],
        "observed_ts timestamp, temperature_c double, precipitation_mm double, wind_kmh double, source string",
    )
    r = T.weather_hourly(obs).first()
    assert r["temp_c"] == 12.0 and r["precip_mm"] == 1.0 and r["wind_kmh"] == 5.0
