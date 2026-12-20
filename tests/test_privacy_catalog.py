import hashlib
import os

import yaml

from bikeflow import privacy as PV

ROOT = os.path.dirname(os.path.dirname(__file__))


def test_pseudonymization_matches_hashlib_and_hides_identity(spark):
    df = spark.createDataFrame(
        [("u1", "Ana", "Martin", "a@x.invalid", 1990, "S1.01", "2022-05-05", "true", 10),
         ("u2", "Bob", "Durand", "b@x.invalid", 1960, "S1.01", "2021-01-01", "false", 3)],
        "user_id string, first_name string, last_name string, email string, birth_year int, home_station_short_name string, signup_date string, consent_analytics string, trips_last_90d int",
    )
    out = PV.to_silver_subscribers(df, "sel-secret", 2026)
    assert set(out.columns) == {"user_key", "age_band", "home_station_short_name", "signup_date", "trips_last_90d"}
    rows = out.collect()
    assert len(rows) == 1                                   # u2 n'a pas consenti : exclu
    assert rows[0]["user_key"] == hashlib.sha256(b"sel-secretu1").hexdigest()   # = clé recalculée par gdpr_erase.py
    assert rows[0]["age_band"] == "35-49"


def test_empty_salt_is_refused():
    import pytest

    with pytest.raises(ValueError):
        PV.pseudonymize_key("user_id", "")


def test_small_groups_are_suppressed(spark):
    df = spark.createDataFrame([("n1", 12), ("n2", 3), ("n3", 5)], "neighborhood string, n_subscribers long")
    kept = {r["neighborhood"] for r in PV.suppress_small_groups(df, k=5).collect()}
    assert kept == {"n1", "n3"}


def test_catalog_has_no_personal_column_in_silver_or_gold():
    with open(os.path.join(ROOT, "governance", "catalog.yml"), encoding="utf-8") as fh:
        cat = yaml.safe_load(fh)
    names = [t["name"] for t in cat["tables"]]
    assert len(names) == len(set(names))
    for t in cat["tables"]:
        assert t["owner"] in cat["owners"]
        if t["layer"] in ("silver", "gold"):
            assert "personnelle" not in t.get("columns", {}).values(), t["name"]
            assert t.get("classification_default") != "personnelle"
    # toute table Bronze qui contient des colonnes personnelles doit avoir une durée de conservation
    for t in cat["tables"]:
        if "personnelle" in t.get("columns", {}).values():
            assert t.get("retention_days"), t["name"]


def test_geo_grid_fallback():
    from bikeflow.geo import assign_neighborhoods

    labels = assign_neighborhoods([40.7411, 40.7412, 41.5], [-73.985, -73.986, -74.2])
    assert labels[0] == labels[1] and labels[0] != labels[2] and labels[0].startswith("zone_")
