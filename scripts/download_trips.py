"""Télécharge les fichiers mensuels de trajets Citi Bike (New York) depuis le bucket public S3 et extrait les CSV.

  python scripts/download_trips.py --months 202610 202611 --out data/trips

Les fichiers "JC-..." sont ceux de Jersey City : ils ne sont PAS téléchargés ici (le réseau étudié est New York).
Si le téléchargement échoue (nom de fichier différent), ouvrez https://s3.amazonaws.com/tripdata/index.html et téléchargez à la main.
"""
import argparse
import io
import os
import urllib.request
import zipfile

BASE = "https://s3.amazonaws.com/tripdata"


def extract_csvs(data: bytes, out: str) -> int:
    n = 0
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for info in z.infolist():
            name = os.path.basename(info.filename)
            if info.filename.startswith("__MACOSX") or not name:
                continue
            if name.lower().endswith(".csv"):
                with z.open(info) as src, open(os.path.join(out, name), "wb") as dst:
                    dst.write(src.read())
                print("  extrait :", name)
                n += 1
            elif name.lower().endswith(".zip"):  # zip imbriqué (anciennes archives)
                n += extract_csvs(z.read(info), out)
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="+", required=True, help="ex. 202610 202611")
    ap.add_argument("--out", default="data/trips")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    for m in args.months:
        url = f"{BASE}/{m}-citibike-tripdata.zip"
        print("Téléchargement", url)
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                data = r.read()
        except Exception as exc:  # noqa: BLE001
            print(f"  ÉCHEC : {exc}")
            continue
        print(f"  {len(data) / 1e6:.0f} Mo, extraction...")
        if extract_csvs(data, args.out) == 0:
            print("  Aucun CSV trouvé dans l'archive.")


if __name__ == "__main__":
    main()
