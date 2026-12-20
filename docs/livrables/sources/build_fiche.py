"""Fiche de contribution : une seule source de contenu -> docs/FICHE_CONTRIBUTION.md et PDF A4.

Usage : python build_fiche.py [--repo DOSSIER_DU_DEPOT]
La répartition est une PROPOSITION : les deux étudiants la vérifient et la corrigent avant de signer.
"""
import argparse
import html
import re
import subprocess
from pathlib import Path

import fitz  # PyMuPDF

HERE = Path(__file__).resolve().parent
NB = "\u00a0"

NOTE = (
    "Ce document présente une répartition équilibrée proposée (50 % / 50 %). Avant de le signer et de le remettre, "
    "les deux étudiants vérifient qu'il correspond au travail réellement effectué et le corrigent si besoin : "
    "aucun travail ne doit être attribué à tort."
)
FILES_NOTE = (
    "Les fichiers cités indiquent où se trouve chaque partie du travail dans le dépôt ; "
    "ils ne valent pas attribution exclusive."
)

STUDENTS = [
    {
        "name": "Safaa HASSANI",
        "share": 50,
        "resp": [
            "Analyse des besoins et définition de la problématique",
            "Recherche, collecte, génération et documentation des jeux de données",
            "Ingestion et prétraitement des données",
            "Participation au pipeline de machine learning",
            "Vérification de la qualité des données et tests",
            "Contribution au rapport",
            "Préparation de la soutenance orale",
        ],
        "deliv": [
            "Problématique et exigences : rapport, chapitres 2 à 4",
            "Données : `scripts/download_trips.py`, `download_weather.py`, `generate_sample_data.py`, "
            "`generate_subscribers.py`, `collector/simulator.py` ; README, section 8",
            "Ingestion : `connect/` (2 connecteurs Kafka Connect), `collector/collector.py`",
            "Prétraitement : `jobs/speed_layer.py`, `src/bikeflow/speed.py`, `transforms.py`, "
            "`jobs/batch_trips.py`, `batch_weather.py`",
            "Qualité : `src/bikeflow/quality.py` (19 règles Great Expectations, quarantaine), "
            "`tests/test_transforms.py`, `test_simulator.py`",
        ],
    },
    {
        "name": "Ayoub LAFDAIGUI",
        "share": 50,
        "resp": [
            "Architecture du système et planification",
            "Développement backend et intégration",
            "Participation au pipeline de machine learning",
            "Tableaux de bord et visualisation des données",
            "Configuration Docker et déploiement",
            "Tests, validation et évaluation des performances",
            "Contribution au rapport",
            "Préparation de la soutenance orale",
        ],
        "deliv": [
            "Architecture Lambda et lakehouse médaillon : `docs/ARCHITECTURE.md` ; rapport, chapitre 6",
            "Backend : `src/bikeflow/` (`config.py`, `delta_utils.py`, `pg.py`, `spark_session.py`), "
            "`jobs/gold_serving.py`, `publish_serving.py`",
            "Tableaux de bord : `superset/` (pilotage métier), `grafana/` (surveillance temps réel)",
            "Déploiement : `docker-compose.yml` (16 services, profils), `docker/` (Dockerfiles, initialisation PostgreSQL), "
            "`.env.example`",
            "Validation : `docs/CDC_AUDIT.md` (conformité au cahier des charges, incidents et corrections)",
        ],
    },
]

SHARED = [
    ("Planification du projet et décisions techniques", "`docs/FICHE_PROPOSITION.md`, README"),
    ("Validation de l'architecture", "`docs/ARCHITECTURE.md`"),
    (
        "Pipeline de machine learning et analyse des résultats",
        "`src/bikeflow/features.py`, `jobs/train_model.py`, `predict.py`, `evaluate_predictions.py` ; "
        "suivi MLflow ; rapport, chapitre 9",
    ),
    (
        "RGPD et gouvernance des données",
        "`src/bikeflow/privacy.py`, `jobs/subscribers.py`, `gdpr_erase.py`, `retention.py`, `catalog.py`, "
        "`governance/catalog.yml`, `docs/RGPD.md`",
    ),
    (
        "Intégration et tests de bout en bout",
        "`airflow/dags/bikeflow_lambda.py` (12 tâches), 24 tests automatiques (`tests/`), `docs/DEMO.md`",
    ),
    ("Documentation finale et présentation", "rapport, présentation, guide de démonstration, cette fiche"),
]


def md_inline(s: str) -> str:
    return s


def html_inline(s: str) -> str:
    s = html.escape(s)
    s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
    s = re.sub(r" ([;:%])", NB + r"\1", s)
    return s


def write_markdown(repo: Path) -> None:
    out = [
        "# Fiche de contribution — BikeFlow",
        "",
        "Projet « Processus décisionnel Big Data », EMSI 2026-2027 · encadrante : Mme Soukaina Gouraguine.",
        "Version PDF à signer : [`livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf`]"
        "(livrables/04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf).",
        "",
        f"> **Répartition proposée, à confirmer.** {NOTE}",
        "",
        "## Répartition par étudiant",
        "",
        "| Étudiant | Responsabilités | Livrables principaux | Part |",
        "|---|---|---|---|",
    ]
    for s in STUDENTS:
        resp = "<br>".join("• " + r for r in s["resp"])
        deliv = "<br>".join("• " + d for d in s["deliv"])
        out.append(f"| **{s['name']}** | {resp} | {deliv} | **{s['share']} %** |")
    out += [
        f"| **Total** | | | **{sum(s['share'] for s in STUDENTS)} %** |",
        "",
        FILES_NOTE,
        "",
        "## Responsabilités partagées",
        "",
        "Assurées ensemble, à parts égales (incluses dans la répartition ci-dessus).",
        "",
        "| Responsabilité | Livrables associés |",
        "|---|---|",
    ]
    out += [f"| {r} | {d} |" for r, d in SHARED]
    out += [
        "",
        "## Validation",
        "",
        "| | Nom | Date | Signature |",
        "|---|---|---|---|",
        "| Étudiante | Safaa HASSANI | | |",
        "| Étudiant | Ayoub LAFDAIGUI | | |",
        "| Encadrante (visa) | Mme Soukaina Gouraguine | | |",
        "",
    ]
    (repo / "docs" / "FICHE_CONTRIBUTION.md").write_text("\n".join(out), encoding="utf-8")


CSS = """
:root{--ink:#0B1F24;--deep:#12343B;--green:#0E9F6E;--mint:#E7F5EF;--peach:#FEF1E7;--sky:#EEF4F8;--line:#DCE5E2;--muted:#55656D}
@page{size:A4;margin:14mm 15mm 16mm 15mm;
  @bottom-left{content:"BikeFlow · Fiche de contribution · EMSI 2026–2027";font-family:Calibri,sans-serif;font-size:8.5pt;color:#64748B}
  @bottom-right{content:counter(page) " / " counter(pages);font-family:Calibri,sans-serif;font-size:8.5pt;color:#64748B}}
html{font-family:Calibri,sans-serif;font-size:10pt;color:var(--ink);line-height:1.33;-webkit-print-color-adjust:exact;print-color-adjust:exact}
body{margin:0}
.head{display:grid;grid-template-columns:40mm 1fr;gap:7mm;align-items:center;background:var(--sky);border-radius:3mm;padding:5mm 6mm;margin:0 0 4mm}
.head img{width:40mm;height:auto;display:block}
.head .k{font-size:8.6pt;letter-spacing:.06em;color:var(--green);font-weight:700}
.head .t{font-family:"Century Gothic",sans-serif;font-weight:700;font-size:21pt;line-height:1.12;margin:1mm 0}
.head .s{font-size:10.4pt;color:var(--deep)}
.head .m{font-size:9.4pt;color:var(--muted);margin-top:2mm;line-height:1.4}
.note{background:var(--peach);border-radius:2.5mm;padding:2.8mm 4mm;margin:0 0 4mm}
.note b{color:#9A3412}
h2{font-family:"Century Gothic",sans-serif;font-size:13pt;color:var(--deep);margin:5mm 0 2.2mm;break-after:avoid}
table{width:100%;border-collapse:collapse;margin:0 0 2mm}
th{background:var(--deep);color:#fff;text-align:left;padding:1.5mm 2.2mm;font-weight:700;font-size:9.2pt;vertical-align:bottom}
td{padding:1.8mm 2.2mm;border-bottom:0.25mm solid var(--line);vertical-align:top;font-size:9.2pt}
tr{break-inside:avoid}
td ul{margin:0;padding-left:4mm}
td li{margin:0 0 0.9mm}
td li::marker{color:var(--green);font-weight:700}
.who{font-family:"Century Gothic",sans-serif;font-weight:700;font-size:10.5pt;color:var(--deep)}
.pct{font-family:"Century Gothic",sans-serif;font-weight:700;font-size:17pt;color:var(--green);text-align:center;vertical-align:middle;white-space:nowrap}
tr.total td{background:var(--mint);font-weight:700;vertical-align:middle}
h2.page{break-before:page}
code{font-family:Consolas,monospace;font-size:7.9pt;background:#EEF3F1;padding:0 0.7mm;border-radius:0.8mm}
.small{font-size:8.8pt;color:var(--muted);margin:0 0 3mm}
.sig{display:grid;grid-template-columns:1fr 1fr 1fr;gap:5mm;margin-top:2mm;break-inside:avoid}
.sig>div{border:0.3mm solid var(--line);border-radius:2.5mm;padding:3mm 3.5mm;height:34mm;position:relative}
.sig .r{font-size:8.6pt;color:var(--muted)}
.sig .n{font-weight:700;color:var(--deep);font-size:10pt;margin:0.5mm 0 2mm}
.sig .l{font-size:8.6pt;color:var(--muted);position:absolute;left:3.5mm;right:3.5mm}
.sig .l1{bottom:15mm}.sig .l2{bottom:4mm}
"""


def build_pdf(repo: Path, out: Path) -> None:
    rows = ""
    for s in STUDENTS:
        resp = "".join(f"<li>{html_inline(r)}</li>" for r in s["resp"])
        deliv = "".join(f"<li>{html_inline(d)}</li>" for d in s["deliv"])
        rows += (
            f'<tr><td class="who">{html.escape(s["name"])}</td><td><ul>{resp}</ul></td>'
            f'<td><ul>{deliv}</ul></td><td class="pct">{s["share"]}{NB}%</td></tr>'
        )
    total = sum(s["share"] for s in STUDENTS)
    rows += f'<tr class="total"><td>Total</td><td></td><td></td><td class="pct">{total}{NB}%</td></tr>'
    shared = "".join(f"<tr><td>{html_inline(r)}</td><td>{html_inline(d)}</td></tr>" for r, d in SHARED)
    logo = (HERE / "assets" / "emsi_logo.png").resolve().as_uri()
    sig = "".join(
        f'<div><div class="r">{r}</div><div class="n">{n}</div>'
        f'<div class="l l1">Date : ……………………………</div><div class="l l2">Signature :</div></div>'
        for r, n in (("Étudiante", "Safaa HASSANI"), ("Étudiant", "Ayoub LAFDAIGUI"), ("Encadrante (visa)", f"Mme{NB}Soukaina GOURAGUINE"))
    )
    doc = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>BikeFlow : fiche de contribution</title>
<style>{CSS}</style></head><body>
<div class="head"><img src="{logo}" alt="Logo de l'EMSI"><div>
<div class="k">BIKEFLOW · PROCESSUS DÉCISIONNEL BIG DATA · 2026–2027</div>
<div class="t">Fiche de contribution</div>
<div class="s">Prévoir la disponibilité des vélos en libre-service à +30 et +60 minutes</div>
<div class="m">Binôme : Safaa HASSANI et Ayoub LAFDAIGUI<br>Encadré par Mme{NB}Soukaina GOURAGUINE<br>
École Marocaine des Sciences de l'Ingénieur (EMSI) · Décembre 2026</div></div></div>
<div class="note"><b>Répartition proposée, à confirmer.</b> {html_inline(NOTE)}</div>
<h2>Répartition par étudiant</h2>
<table><colgroup><col style="width:25mm"><col style="width:60mm"><col><col style="width:19mm"></colgroup>
<thead><tr><th>Étudiant</th><th>Responsabilités</th><th>Livrables principaux</th><th>Part</th></tr></thead>
<tbody>{rows}</tbody></table>
<p class="small">{html_inline(FILES_NOTE)}</p>
<h2 class="page">Responsabilités partagées</h2>
<p class="small">Assurées ensemble, à parts égales (incluses dans la répartition ci-dessus).</p>
<table><colgroup><col style="width:62mm"><col></colgroup>
<thead><tr><th>Responsabilité</th><th>Livrables associés</th></tr></thead><tbody>{shared}</tbody></table>
<h2>Validation</h2>
<div class="sig">{sig}</div>
</body></html>"""
    tmp = HERE / "_fiche_build.html"
    tmp.write_text(doc, encoding="utf-8")
    out.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["node", str(HERE / "render_pdf.js"), str(tmp), str(out)], check=True, cwd=HERE)
    tmp.unlink()
    pdf = fitz.open(out)
    pdf.set_metadata({
        "title": "BikeFlow : fiche de contribution (répartition proposée)",
        "author": "Safaa Hassani, Ayoub Lafdaigui",
        "subject": "Processus décisionnel Big Data, EMSI 2026-2027 (encadrante : Mme Soukaina Gouraguine)",
    })
    pdf.save(str(out) + ".tmp", garbage=3, deflate=True)
    n = pdf.page_count
    pdf.close()
    Path(str(out) + ".tmp").replace(out)
    print(f"{out.name} : {n} page(s)")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", type=Path, default=HERE.parents[2])
    a = ap.parse_args()
    write_markdown(a.repo)
    build_pdf(a.repo, a.repo / "docs" / "livrables" / "04_Fiche_contribution" / "BikeFlow_Fiche_Contribution.pdf")


if __name__ == "__main__":
    main()
