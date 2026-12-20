"""Affectation des stations à un quartier.

1. Si un fichier GeoJSON de quartiers est fourni (data/reference/neighborhoods.geojson), on fait un point-dans-polygone.
2. Sinon (ou pour les points hors polygones), on utilise une grille de ~2 km : "zone_<lat>_<lon>".
"""
from __future__ import annotations

import json
import os

NAME_KEYS = ("NTAName", "ntaname", "nta_name", "neighborhood", "name", "NAME")


def grid_label(lat: float, lon: float, step: float = 0.02) -> str:
    return f"zone_{round(lat / step) * step:.2f}_{round(lon / step) * step:.2f}"


def _feature_name(props: dict) -> str | None:
    for k in NAME_KEYS:
        if props.get(k):
            return str(props[k])
    return None


def assign_neighborhoods(lats, lons, geojson_path: str | None = None) -> list[str]:
    labels = [None] * len(lats)
    if geojson_path and os.path.exists(geojson_path):
        from shapely.geometry import Point, shape
        from shapely.strtree import STRtree

        with open(geojson_path, encoding="utf-8") as fh:
            feats = json.load(fh)["features"]
        geoms, names = [], []
        for f in feats:
            name = _feature_name(f.get("properties", {}))
            if name and f.get("geometry"):
                geoms.append(shape(f["geometry"]))
                names.append(name)
        if geoms:
            tree = STRtree(geoms)
            for i, (la, lo) in enumerate(zip(lats, lons)):
                if la is None or lo is None:
                    continue
                hits = tree.query(Point(lo, la), predicate="intersects")
                if len(hits):
                    labels[i] = names[int(hits[0])]
    return [
        lab if lab else (grid_label(la, lo) if la is not None and lo is not None else "inconnu")
        for lab, la, lo in zip(labels, lats, lons)
    ]
