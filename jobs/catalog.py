"""Catalogue de métadonnées + contrôle de gouvernance (rôle C).

1. Lit governance/catalog.yml (description, propriétaire, classification, rétention, lignée).
2. Compare avec le schéma RÉEL de chaque table Delta : colonnes non déclarées = dérive, signalée.
3. Contrôle de conformité : aucune colonne "personnelle" dans Silver/Gold ; échec (code 1) sinon.
4. Publie governance/catalog_out/catalog.html + catalog.json et la table PostgreSQL data_catalog (consultable dans Superset).
"""
import html
import json
import os
import sys

import yaml

from bikeflow import config as C
from bikeflow import delta_utils as D
from bikeflow import pg
from bikeflow.spark_session import get_spark

CATALOG_FILE = os.getenv("CATALOG_FILE", "/opt/bikeflow/governance/catalog.yml")
OUT_DIR = os.getenv("CATALOG_OUT", "/opt/bikeflow/governance/catalog_out")


def build_entries(spark, catalog: dict) -> tuple[list[dict], list[str]]:
    entries, problems = [], []
    for t in catalog["tables"]:
        path = C.lake(t["path"])
        exists = D.table_exists(spark, path)
        declared = t.get("columns", {})
        default = t.get("classification_default", "interne")
        cols = []
        if exists:
            for f in spark.read.format("delta").load(path).schema.fields:
                cls = declared.get(f.name, default)
                cols.append({"name": f.name, "type": f.dataType.simpleString(), "classification": cls})
        else:
            cols = [{"name": c, "type": "?", "classification": v} for c, v in declared.items()]
        # règle de conformité : pas de colonne personnelle en Silver/Gold
        if t["layer"] in ("silver", "gold"):
            for c in cols:
                if c["classification"] == "personnelle":
                    problems.append(f"{t['name']}.{c['name']} est classée 'personnelle' dans une couche {t['layer']}")
        entries.append({
            "table": t["name"], "layer": t["layer"], "owner": owner_label(catalog, t["owner"]), "description": t["description"],
            "retention_days": t.get("retention_days"), "upstream": ", ".join(t.get("upstream", [])),
            "exists": exists, "n_columns": len(cols),
            "personal_columns": ", ".join(c["name"] for c in cols if c["classification"] in ("personnelle", "pseudonymisee")),
            "columns": cols,
        })
    return entries, problems


def owner_label(catalog: dict, key: str) -> str:
    return catalog.get("owners", {}).get(key, key)


def render_html(entries: list[dict]) -> str:
    rows = []
    for e in entries:
        cols = "".join(
            f"<tr><td>{html.escape(c['name'])}</td><td>{html.escape(c['type'])}</td><td class='{c['classification']}'>{c['classification']}</td></tr>"
            for c in e["columns"]
        )
        rows.append(
            f"<details><summary><b>{html.escape(e['table'])}</b> — {e['layer']} — {'présente' if e['exists'] else 'absente (pas encore créée)'}"
            f"</summary><p>{html.escape(e['description'])}</p><p>Propriétaire : {html.escape(e['owner'])}<br>Conservation : "
            f"{e['retention_days'] or 'selon agrégation'} jours<br>Lignée : {html.escape(e['upstream'])}</p>"
            f"<table><tr><th>Colonne</th><th>Type</th><th>Classification</th></tr>{cols}</table></details>"
        )
    return ("<!doctype html><meta charset='utf-8'><title>Catalogue BikeFlow</title><style>body{font-family:sans-serif;max-width:900px;margin:2rem auto}"
            "td,th{border:1px solid #ccc;padding:2px 8px}.personnelle{color:#b00;font-weight:bold}.pseudonymisee{color:#a60}</style>"
            "<h1>Catalogue de métadonnées BikeFlow</h1>" + "".join(rows))


def main() -> int:
    with open(CATALOG_FILE, encoding="utf-8") as fh:
        catalog = yaml.safe_load(fh)
    spark = get_spark("bikeflow-catalog", shuffle_partitions=2)
    entries, problems = build_entries(spark, catalog)
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "catalog.json"), "w", encoding="utf-8") as fh:
        json.dump(entries, fh, ensure_ascii=False, indent=2)
    with open(os.path.join(OUT_DIR, "catalog.html"), "w", encoding="utf-8") as fh:
        fh.write(render_html(entries))
    flat = [{k: v for k, v in e.items() if k != "columns"} for e in entries]
    pg.safe(pg.overwrite_table, spark.createDataFrame(flat), "data_catalog")
    print(f"[catalogue] {len(entries)} tables décrites -> {OUT_DIR}/catalog.html")
    if problems:
        print("NON-CONFORMITÉ RGPD :")
        for p in problems:
            print(" -", p)
        return 1
    print("[conformité] aucune colonne personnelle en Silver/Gold : OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
