"""Collecteur : alimente Kafka avec les données de disponibilité des stations et la météo.

Modes :
  --mode live           interroge l'API GBFS de Citi Bike + Open-Meteo (données réelles, sans Kafka Connect)
  --mode weather-only   météo seule (Open-Meteo) : complète Kafka Connect, qui ne lit que GBFS
  --mode simulate       génère un historique synthétique accéléré (voir simulator.py)
  --mode simulate-live  génère un flux synthétique continu en temps réel (démo du dashboard)

Topics Kafka :
  gbfs.station_status        un message JSON par station et par relevé
  gbfs.station_information   un message JSON par station (référentiel)
  weather.current            un message JSON par observation météo
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

import simulator

GBFS_STATUS = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
GBFS_INFO = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"
# New York (Manhattan). Open-Meteo : API gratuite sans clé.
WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast?latitude=40.7128&longitude=-74.0060"
    "&current=temperature_2m,precipitation,wind_speed_10m&timezone=UTC"
)

T_STATUS, T_INFO, T_WEATHER = "gbfs.station_status", "gbfs.station_information", "weather.current"

log = logging.getLogger("collector")
STOP = False


def _handle_stop(*_):
    global STOP
    STOP = True


def make_producer() -> Producer:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "compression.type": "lz4",
            "enable.idempotence": True,
        }
    )


def send(producer: Producer, topic: str, key: str | None, payload: dict) -> None:
    def _cb(err, _msg):
        if err is not None:
            log.error("Échec d'envoi Kafka : %s", err)

    producer.produce(topic, key=(key or "").encode(), value=json.dumps(payload).encode(), on_delivery=_cb)
    producer.poll(0)


def http_json(url: str, retries: int = 3, timeout: int = 20) -> dict | None:
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=timeout, headers={"User-Agent": "bikeflow-student-project/1.0"})
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # réseau, HTTP, JSON : on réessaie puis on abandonne ce cycle
            log.warning("GET %s (essai %d/%d) : %s", url, attempt, retries, exc)
            time.sleep(2 * attempt)
    return None


# ------------------------------------------------------------------ mode live
def publish_station_info(producer: Producer) -> int:
    data = http_json(GBFS_INFO)
    if not data:
        return 0
    now = int(time.time())
    n = 0
    for s in data["data"]["stations"]:
        send(
            producer,
            T_INFO,
            s.get("station_id"),
            {
                "station_id": s.get("station_id"),
                "short_name": s.get("short_name"),
                "name": s.get("name"),
                "lat": s.get("lat"),
                "lon": s.get("lon"),
                "capacity": s.get("capacity"),
                "region_id": None if s.get("region_id") is None else str(s.get("region_id")),
                "polled_at": now,
                "source": "citibike_gbfs",
            },
        )
        n += 1
    return n


def publish_status(producer: Producer, last_feed_ts: int | None) -> int | None:
    data = http_json(GBFS_STATUS)
    if not data:
        return last_feed_ts
    feed_ts = data.get("last_updated") or int(time.time())
    if last_feed_ts is not None and feed_ts == last_feed_ts:
        log.info("Flux inchangé (last_updated=%s) : rien à publier", feed_ts)
        return last_feed_ts
    now = int(time.time())
    for s in data["data"]["stations"]:
        send(
            producer,
            T_STATUS,
            s.get("station_id"),
            {
                "station_id": s.get("station_id"),
                "num_bikes_available": s.get("num_bikes_available"),
                "num_ebikes_available": s.get("num_ebikes_available", 0),
                "num_bikes_disabled": s.get("num_bikes_disabled"),
                "num_docks_available": s.get("num_docks_available"),
                "num_docks_disabled": s.get("num_docks_disabled"),
                "is_installed": s.get("is_installed"),
                "is_renting": s.get("is_renting"),
                "is_returning": s.get("is_returning"),
                "last_reported": s.get("last_reported"),
                "feed_last_updated": feed_ts,
                "polled_at": now,
                "source": "citibike_gbfs",
            },
        )
    log.info("Publié %d stations (feed %s)", len(data["data"]["stations"]), feed_ts)
    return feed_ts


def publish_weather(producer: Producer) -> None:
    data = http_json(WEATHER_URL)
    if not data or "current" not in data:
        return
    cur = data["current"]
    observed = datetime.fromisoformat(cur["time"]).replace(tzinfo=timezone.utc)
    send(
        producer,
        T_WEATHER,
        "nyc",
        {
            "observed_at": int(observed.timestamp()),
            "temperature_c": cur.get("temperature_2m"),
            "precipitation_mm": cur.get("precipitation"),
            "wind_kmh": cur.get("wind_speed_10m"),
            "polled_at": int(time.time()),
            "source": "open-meteo",
        },
    )


def run_live(poll_seconds: int) -> None:
    producer = make_producer()
    last_feed = None
    last_info = 0.0
    last_weather = 0.0
    log.info("Mode LIVE : relevé toutes les %d s", poll_seconds)
    while not STOP:
        started = time.time()
        if started - last_info > 6 * 3600:
            log.info("Référentiel stations : %d publiées", publish_station_info(producer))
            last_info = started
        last_feed = publish_status(producer, last_feed)
        if started - last_weather > 900:
            publish_weather(producer)
            last_weather = started
        producer.flush(10)
        slept = 0.0
        while not STOP and slept < max(1.0, poll_seconds - (time.time() - started)):
            time.sleep(1)
            slept += 1
    producer.flush(10)


def run_weather_only(poll_seconds: int) -> None:
    producer = make_producer()
    log.info("Mode WEATHER-ONLY : observation météo toutes les %d s", poll_seconds)
    while not STOP:
        started = time.time()
        publish_weather(producer)
        producer.flush(10)
        while not STOP and time.time() - started < poll_seconds:
            time.sleep(1)
    producer.flush(10)


# ------------------------------------------------------------------ mode simulate
def run_simulation(days: int, n_stations: int, step_seconds: int, dirty_rate: float, seed: int) -> None:
    producer = make_producer()
    stations = simulator.make_stations(n_stations, seed)
    now = int(time.time())
    start = (now - days * 86400) // step_seconds * step_seconds
    for s in stations:
        send(producer, T_INFO, s["station_id"], {**s, "polled_at": start, "source": "simulator"})
    producer.flush(30)
    state = simulator.init_state(stations, seed)
    total = 0
    last_weather = -1
    t = start
    log.info("Simulation : %d stations, %d jours, pas de %d s", n_stations, days, step_seconds)
    while t <= now and not STOP:
        simulator.step(state, t, step_seconds)
        for msg in simulator.status_messages(state, t, dirty_rate):
            send(producer, T_STATUS, msg["station_id"], msg)
            total += 1
        if t // 900 != last_weather:  # une observation météo toutes les 15 min
            w = simulator.weather_at(t)
            send(producer, T_WEATHER, "sim", {"observed_at": t, **w, "polled_at": t, "source": "simulator"})
            last_weather = t // 900
        t += step_seconds
        if total % 20000 < n_stations:
            producer.flush(30)
    producer.flush(60)
    log.info("Simulation terminée : %d messages station_status", total)


def run_simulation_live(n_stations: int, step_seconds: int, dirty_rate: float, seed: int) -> None:
    """Flux synthétique continu : un relevé par station toutes les `step_seconds` secondes (temps réel)."""
    producer = make_producer()
    stations = simulator.make_stations(n_stations, seed)
    now = int(time.time())
    for s in stations:
        send(producer, T_INFO, s["station_id"], {**s, "polled_at": now, "source": "simulator"})
    producer.flush(30)
    state = simulator.init_state(stations, seed)
    last_weather = -1
    log.info("Simulation LIVE : %d stations, un relevé toutes les %d s", n_stations, step_seconds)
    while not STOP:
        started = time.time()
        t = int(started)
        simulator.step(state, t, step_seconds)
        for msg in simulator.status_messages(state, t, dirty_rate):
            send(producer, T_STATUS, msg["station_id"], msg)
        if t // 900 != last_weather:
            send(producer, T_WEATHER, "sim", {"observed_at": t, **simulator.weather_at(t), "polled_at": t, "source": "simulator"})
            last_weather = t // 900
        producer.flush(10)
        while not STOP and time.time() - started < step_seconds:
            time.sleep(0.5)
    producer.flush(10)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["live", "weather-only", "simulate", "simulate-live"], default="live")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--stations", type=int, default=200)
    ap.add_argument("--step-seconds", type=int, default=300)
    ap.add_argument("--dirty-rate", type=float, default=0.002, help="part de messages volontairement invalides")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    if args.mode == "live":
        run_live(int(os.getenv("POLL_SECONDS", "300")))
    elif args.mode == "weather-only":
        run_weather_only(int(os.getenv("POLL_SECONDS", "900")))
    elif args.mode == "simulate-live":
        run_simulation_live(args.stations, args.step_seconds, args.dirty_rate, args.seed)
    else:
        run_simulation(args.days, args.stations, args.step_seconds, args.dirty_rate, args.seed)
    return 0


if __name__ == "__main__":
    sys.exit(main())
