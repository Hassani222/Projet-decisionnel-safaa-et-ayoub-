"""Génère des CSV de trajets et de météo SYNTHÉTIQUES, au même format que les vrais fichiers, alignés sur le simulateur Kafka.

À utiliser pour tester la chaîne sans télécharger les vrais fichiers (ou en complément).
  python scripts/generate_sample_data.py --days 7 --stations 200 --out data
Les stations (short_name) sont celles du simulateur : les deux chemins se rejoignent donc dans le cube Gold.
Les trajets sont plausibles (pointes du matin et du soir, effet météo) mais ne sont pas calculés à partir des stocks de vélos simulés :
la réconciliation affichera donc une corrélation modeste. Avec les vrais fichiers Citi Bike elle est mesurée sur de vraies données.
"""
import argparse
import os
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
import simulator  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--stations", type=int, default=200)
    ap.add_argument("--out", default="data")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--trips-per-station-peak", type=float, default=3.0)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed + 99)
    stations = simulator.make_stations(args.stations, args.seed)
    kind = np.random.default_rng(args.seed + 1).choice([-1.0, 1.0], size=len(stations))  # même tirage que le simulateur
    short = np.array([s["short_name"] for s in stations])
    names = np.array([s["name"] for s in stations])
    lat = np.array([s["lat"] for s in stations])
    lon = np.array([s["lon"] for s in stations])

    now = int(time.time())
    start = (now - args.days * 86400) // 3600 * 3600
    rows, weather_rows = [], []
    ride = 0
    for t in range(start, now, 3600):
        hour = (t % 86400) / 3600.0
        w = simulator.weather_at(t)
        weather_rows.append((pd.Timestamp(t, unit="s").strftime("%Y-%m-%dT%H:%M"), w["temperature_c"], w["precipitation_mm"], w["wind_kmh"]))
        pattern = simulator.hourly_pattern(hour)
        activity = 0.25 + 0.75 * (np.exp(-0.5 * ((hour - 8.5) / 1.8) ** 2) + np.exp(-0.5 * ((hour - 17.5) / 2.2) ** 2))
        factor = activity / (1.0 + 0.5 * w["precipitation_mm"])
        n = rng.poisson(args.trips_per_station_peak * len(stations) * factor)
        if n == 0:
            continue
        w_start = np.clip(1.0 - kind * pattern * 0.6, 0.05, None)   # on part des zones résidentielles le matin
        w_end = np.clip(1.0 + kind * pattern * 0.6, 0.05, None)
        s_idx = rng.choice(len(stations), size=n, p=w_start / w_start.sum())
        e_idx = rng.choice(len(stations), size=n, p=w_end / w_end.sum())
        offs = rng.integers(0, 3600, size=n)
        dur = np.clip(rng.lognormal(mean=6.5, sigma=0.55, size=n), 70, 7200).astype(int)
        for i in range(n):
            st = t + int(offs[i])
            ride += 1
            rows.append((
                f"SIM{ride:09d}", "electric_bike" if rng.random() < 0.3 else "classic_bike",
                pd.Timestamp(st, unit="s").strftime("%Y-%m-%d %H:%M:%S"),
                pd.Timestamp(st + int(dur[i]), unit="s").strftime("%Y-%m-%d %H:%M:%S"),
                names[s_idx[i]], short[s_idx[i]], names[e_idx[i]], short[e_idx[i]],
                lat[s_idx[i]], lon[s_idx[i]], lat[e_idx[i]], lon[e_idx[i]],
                "member" if rng.random() < 0.8 else "casual",
            ))
    trips = pd.DataFrame(rows, columns=[
        "ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
        "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
    ])
    # quelques lignes sales pour que les contrôles qualité aient du travail
    bad = trips.sample(frac=0.002, random_state=1).index
    trips.loc[bad, "ended_at"] = trips.loc[bad, "started_at"]
    trips = pd.concat([trips, trips.sample(frac=0.001, random_state=2)])  # doublons

    os.makedirs(os.path.join(args.out, "trips"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "weather"), exist_ok=True)
    tp = os.path.join(args.out, "trips", "sim_trips.csv")
    wp = os.path.join(args.out, "weather", "sim_weather.csv")
    trips.to_csv(tp, index=False)
    pd.DataFrame(weather_rows, columns=["time", "temperature_2m", "precipitation", "wind_speed_10m"]).to_csv(wp, index=False)
    print(f"{len(trips)} trajets -> {tp}\n{len(weather_rows)} heures de météo -> {wp}")


if __name__ == "__main__":
    main()
