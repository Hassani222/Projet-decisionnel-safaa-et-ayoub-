import numpy as np

import simulator


def test_stations_are_deterministic_and_unique():
    a, b = simulator.make_stations(50, seed=1), simulator.make_stations(50, seed=1)
    assert a == b
    assert len({s["station_id"] for s in a}) == 50
    assert len({s["short_name"] for s in a}) == 50
    assert all(15 <= s["capacity"] <= 60 for s in a)


def test_bikes_stay_within_capacity_over_a_week():
    stations = simulator.make_stations(40, seed=3)
    state = simulator.init_state(stations, seed=3)
    cap = np.array([s["capacity"] for s in stations])
    t0 = 1_700_000_000 // 300 * 300
    for i in range(7 * 288):
        simulator.step(state, t0 + i * 300, 300)
        assert (state.bikes >= 0).all() and (state.bikes <= cap).all()


def test_messages_have_expected_fields_and_dirty_records():
    stations = simulator.make_stations(500, seed=5)
    state = simulator.init_state(stations, seed=5)
    msgs = simulator.status_messages(state, 1_700_000_000, dirty_rate=0.2)
    assert len(msgs) == 500
    for key in ("station_id", "num_bikes_available", "num_docks_available", "feed_last_updated", "source"):
        assert key in msgs[0]
    bad = [m for m in msgs if m["station_id"] is None or m["num_bikes_available"] in (-3, 999)]
    assert 40 < len(bad) < 160  # ~20 % de 500, avec marge


def test_morning_pattern_has_both_signs():
    assert simulator.hourly_pattern(8.5) > 0.5
    assert simulator.hourly_pattern(17.5) < -0.5
