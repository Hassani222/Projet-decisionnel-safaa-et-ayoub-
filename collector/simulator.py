"""Simulateur de réseau de vélos en libre-service (stations, disponibilité, météo).

Sert à : (1) tester toute la chaîne sans attendre des semaines de collecte réelle,
(2) rejouer rapidement un historique dans Kafka (démo, soutenance).
Les données sont SYNTHÉTIQUES et étiquetées source="simulator".
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

# Centre de New York (Manhattan) : les stations simulées sont semées autour.
CENTER_LAT, CENTER_LON = 40.7400, -73.9900


def make_stations(n: int = 200, seed: int = 42) -> list[dict]:
    """Stations factices, même format que station_information de GBFS (+ short_name)."""
    rng = np.random.default_rng(seed)
    stations = []
    for i in range(n):
        lat = CENTER_LAT + rng.normal(0, 0.035)
        lon = CENTER_LON + rng.normal(0, 0.030)
        stations.append(
            {
                "station_id": f"sim-{i:05d}",
                "short_name": f"S{i // 4 + 1000}.{i % 4 + 1:02d}",
                "name": f"Simulated St {i}",
                "lat": round(float(lat), 6),
                "lon": round(float(lon), 6),
                "capacity": int(rng.integers(15, 61)),
                "region_id": "sim-1" if lat > CENTER_LAT else "sim-2",
            }
        )
    return stations


def _gauss(h: float, mu: float, sigma: float) -> float:
    return math.exp(-0.5 * ((h - mu) / sigma) ** 2)


def hourly_pattern(hour_float: float) -> float:
    """> 0 le matin (zones résidentielles se vident), < 0 le soir (elles se remplissent)."""
    return _gauss(hour_float, 8.5, 1.4) - _gauss(hour_float, 17.5, 1.8)


def weather_at(ts_epoch: int, seed: int = 7) -> dict:
    """Météo déterministe : cycle jour/nuit + épisodes de pluie."""
    day = ts_epoch / 86400.0
    hour = (ts_epoch % 86400) / 3600.0
    temp = 8.0 + 7.0 * math.sin((hour - 9) / 24 * 2 * math.pi) + 3.0 * math.sin(day / 6.0)
    rain_phase = math.sin(day * 1.7 + seed) + math.sin(day * 0.63 + 2 * seed)
    precip = max(0.0, rain_phase - 1.2) * 3.0
    wind = 8.0 + 4.0 * math.sin(day * 0.9 + hour / 6.0)
    return {
        "temperature_c": round(temp, 2),
        "precipitation_mm": round(precip, 2),
        "wind_kmh": round(max(0.0, wind), 2),
    }


@dataclass
class NetworkState:
    stations: list[dict]
    bikes: np.ndarray
    kind: np.ndarray  # +1 : se vide le matin ; -1 : se remplit le matin (zones de bureaux)
    amp: np.ndarray
    rng: np.random.Generator


def init_state(stations: list[dict], seed: int = 42) -> NetworkState:
    rng = np.random.default_rng(seed + 1)
    cap = np.array([s["capacity"] for s in stations], dtype=float)
    kind = rng.choice([-1.0, 1.0], size=len(stations))
    amp = rng.uniform(0.5, 1.5, size=len(stations))
    bikes = np.round(cap * rng.uniform(0.3, 0.7, size=len(stations)))
    return NetworkState(stations, bikes, kind, amp, rng)


def step(state: NetworkState, ts_epoch: int, step_seconds: int) -> None:
    """Fait avancer le réseau d'un pas de temps."""
    cap = np.array([s["capacity"] for s in state.stations], dtype=float)
    hour = (ts_epoch % 86400) / 3600.0
    w = weather_at(ts_epoch)
    weather_factor = 1.0 / (1.0 + 0.5 * w["precipitation_mm"]) * (0.6 + 0.4 * min(1.0, max(0.0, w["temperature_c"] + 5) / 20))
    pattern = hourly_pattern(hour)
    dt = step_seconds / 3600.0
    # variation attendue (vélos) : forte aux heures de pointe, atténuée par la pluie / le froid
    drift = -state.kind * state.amp * pattern * (cap * 0.9) * dt * weather_factor
    noise = state.rng.normal(0, 0.6, size=len(cap)) * math.sqrt(max(dt * 12, 0.2))
    reversion = (cap * 0.5 - state.bikes) * 0.02 * dt
    state.bikes = np.clip(np.round(state.bikes + drift + noise + reversion), 0, cap)
    # redistribution par camion : stations vides ou pleines de temps en temps
    empty = (state.bikes == 0) & (state.rng.random(len(cap)) < 0.03)
    full = (state.bikes == cap) & (state.rng.random(len(cap)) < 0.03)
    state.bikes = np.where(empty, np.round(cap * 0.4), state.bikes)
    state.bikes = np.where(full, np.round(cap * 0.6), state.bikes)


def status_messages(state: NetworkState, ts_epoch: int, dirty_rate: float = 0.0) -> list[dict]:
    """Un message station_status par station, au format de la source (+ champs de traçabilité)."""
    out = []
    for i, s in enumerate(state.stations):
        bikes = int(state.bikes[i])
        cap = s["capacity"]
        ebikes = int(bikes * 0.3)
        msg = {
            "station_id": s["station_id"],
            "num_bikes_available": bikes,
            "num_ebikes_available": ebikes,
            "num_bikes_disabled": 0,
            "num_docks_available": cap - bikes,
            "num_docks_disabled": 0,
            "is_installed": 1,
            "is_renting": 1,
            "is_returning": 1,
            "last_reported": ts_epoch,
            "feed_last_updated": ts_epoch,
            "polled_at": ts_epoch,
            "source": "simulator",
        }
        if dirty_rate > 0 and state.rng.random() < dirty_rate:
            kind = state.rng.integers(0, 3)
            if kind == 0:
                msg["num_bikes_available"] = -3          # valeur impossible
            elif kind == 1:
                msg["station_id"] = None                  # clé manquante
            else:
                msg["num_bikes_available"] = 999          # capteur aberrant
        out.append(msg)
    return out
