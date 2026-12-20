"""Génère des abonnés SYNTHÉTIQUES (fausses personnes) pour démontrer la pseudonymisation et le droit à l'effacement.

Aucune donnée réelle : noms et e-mails sont inventés. Les trajets Citi Bike publics ne contiennent aucune donnée personnelle,
cette table sert uniquement à travailler la conformité RGPD sur un jeu réaliste.
  python scripts/generate_subscribers.py --n 3000 --out data/subscribers/subscribers.csv
"""
import argparse
import csv
import os
import sys
import uuid

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
import simulator  # noqa: E402

FIRST = ["Alex", "Sam", "Jordan", "Camille", "Maya", "Noah", "Lina", "Leo", "Zoe", "Eli", "Nora", "Adam", "Ines", "Hugo"]
LAST = ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand", "Leroy", "Moreau", "Simon", "Laurent"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=3000)
    ap.add_argument("--stations", type=int, default=200)
    ap.add_argument("--out", default="data/subscribers/subscribers.csv")
    ap.add_argument("--seed", type=int, default=5)
    args = ap.parse_args()
    rng = np.random.default_rng(args.seed)
    stations = simulator.make_stations(args.stations, 42)
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["user_id", "first_name", "last_name", "email", "birth_year", "home_station_short_name",
                    "signup_date", "consent_analytics", "trips_last_90d"])
        for i in range(args.n):
            fn, ln = rng.choice(FIRST), rng.choice(LAST)
            w.writerow([
                str(uuid.UUID(int=int(rng.integers(0, 2**62)) << 64 | i)), fn, ln,
                f"{fn.lower()}.{ln.lower()}{i}@example.invalid", int(rng.integers(1950, 2008)),
                stations[int(rng.integers(0, len(stations)))]["short_name"],
                f"20{int(rng.integers(19, 26))}-{int(rng.integers(1, 13)):02d}-{int(rng.integers(1, 28)):02d}",
                "true" if rng.random() < 0.85 else "false", int(rng.poisson(14)),
            ])
    print(f"{args.n} abonnés synthétiques -> {args.out}")


if __name__ == "__main__":
    main()
