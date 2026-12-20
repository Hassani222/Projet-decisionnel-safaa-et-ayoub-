"""Télécharge la météo horaire historique de New York (API archive Open-Meteo, gratuite, sans clé).

  python scripts/download_weather.py --start 2026-10-01 --end 2026-11-30 --out data/weather/weather.csv
Sortie : CSV avec les colonnes time, temperature_2m, precipitation, wind_speed_10m (heures UTC).
"""
import argparse
import csv
import json
import os
import urllib.parse
import urllib.request

URL = "https://archive-api.open-meteo.com/v1/archive"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", default="data/weather/weather.csv")
    ap.add_argument("--lat", default="40.7128")
    ap.add_argument("--lon", default="-74.0060")
    args = ap.parse_args()
    q = urllib.parse.urlencode({
        "latitude": args.lat, "longitude": args.lon, "start_date": args.start, "end_date": args.end,
        "hourly": "temperature_2m,precipitation,wind_speed_10m", "timezone": "UTC",
    })
    with urllib.request.urlopen(f"{URL}?{q}", timeout=60) as r:
        h = json.load(r)["hourly"]
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["time", "temperature_2m", "precipitation", "wind_speed_10m"])
        for row in zip(h["time"], h["temperature_2m"], h["precipitation"], h["wind_speed_10m"]):
            w.writerow(row)
    print(f"{len(h['time'])} heures -> {args.out}")


if __name__ == "__main__":
    main()
