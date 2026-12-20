"""Construit le rapport PDF : numérote figures et tableaux, génère sommaire et listes, rend avec Chrome (2 passes
pour les numéros de page), puis ajoute signets et métadonnées. Usage : python build_report.py"""
import html
import re
import subprocess
import sys
from pathlib import Path

import fitz  # PyMuPDF

HERE = Path(__file__).parent
SRC = HERE / "report" / "report.html"
TMP = HERE / "report" / "_build.html"
PASS1 = HERE / "report" / "_pass1.pdf"
OUT = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else HERE / "BikeFlow_Rapport.pdf"  # chemin de sortie facultatif

NB = "\u00a0"


def strip_tags(s: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", s)).strip()


def french_typo(text: str) -> str:
    text = re.sub(r" ([;:?!%»])", NB + r"\1", text)
    text = re.sub(r"(«) ", r"\1" + NB, text)
    text = re.sub(r"(\d) (?=\d{3}\b)", r"\1" + NB, text)
    text = re.sub(r"(\d) (min|s|h|ms|Go|M|°C|mm|km/h|jours|j|stations|lignes|tâches)\b", r"\1" + NB + r"\2", text)
    text = re.sub(r"(\d) / (\d)", r"\1" + NB + "/" + NB + r"\2", text)
    text = re.sub(r"\b(Mme|n°) ", r"\1" + NB, text)
    return text


def prepare(src: str, pages: dict) -> tuple[str, list, list, list]:
    head, body = src.split("</style>", 1)
    figs, tabs = [], []

    def fig(m):
        figs.append(strip_tags(m.group(1)))
        n = len(figs)
        return f'<figcaption id="fig{n}"><b>Figure {n}.</b> {m.group(1)}</figcaption>'

    def tab(m):
        tabs.append(strip_tags(m.group(1)))
        n = len(tabs)
        return f'<caption id="tab{n}"><b>Tableau {n}.</b> {m.group(1)}</caption>'

    body = re.sub(r"<figcaption data-fig>(.*?)</figcaption>", fig, body, flags=re.S)
    body = re.sub(r"<caption data-tab>(.*?)</caption>", tab, body, flags=re.S)

    heads = []
    for m in re.finditer(r'<h([12]) id="([^"]+)"[^>]*>(.*?)</h\1>', body, flags=re.S):
        lvl, hid, inner = int(m.group(1)), m.group(2), m.group(3)
        num = re.search(r'<span class="n">(.*?)</span>', inner)
        heads.append((lvl, hid, strip_tags(num.group(1)) if num else "", strip_tags(re.sub(r'<span class="n">.*?</span>', "", inner))))

    def pg(key):
        return str(pages.get(key, "00"))

    toc = "".join(
        f'<a class="l{lvl}" href="#{hid}"><span>{html.escape(n)}{NB if n else ""}{html.escape(t)}</span><span class="d"></span><span>{pg(hid)}</span></a>'
        for lvl, hid, n, t in heads
    )
    lof = "".join(
        f'<a href="#fig{i}"><span><b>Figure {i}.</b> {html.escape(t)}</span><span class="d"></span><span>{pg(f"fig{i}")}</span></a>'
        for i, t in enumerate(figs, 1)
    )
    lot = "".join(
        f'<a href="#tab{i}"><span><b>Tableau {i}.</b> {html.escape(t)}</span><span class="d"></span><span>{pg(f"tab{i}")}</span></a>'
        for i, t in enumerate(tabs, 1)
    )
    body = body.replace("<!--TOC-->", toc).replace("<!--LOF-->", lof).replace("<!--LOT-->", lot)
    body = re.sub(r">([^<]+)<", lambda m: ">" + french_typo(m.group(1)) + "<", body)
    return head + "</style>" + body, heads, figs, tabs


def render(html_text: str, pdf: Path) -> None:
    TMP.write_text(html_text, encoding="utf-8")
    subprocess.run(["node", str(HERE / "render_pdf.js"), str(TMP), str(pdf)], check=True, cwd=HERE)


def find_pages(pdf: Path, heads, figs, tabs) -> dict:
    """Numéro de page de chaque titre, figure et tableau : recherche du texte après les pages de sommaire."""
    doc = fitz.open(pdf)
    texts = [p.get_text("text") for p in doc]
    norm = [re.sub(r"\s+", "", t) for t in texts]
    first = next(i for i, t in enumerate(norm) if "Sommaire1." in t) + 1
    pages = {}

    def locate(key, needle):
        needle = re.sub(r"\s+", "", needle)
        for i in range(first, len(norm)):
            if needle in norm[i]:
                pages[key] = i + 1
                return
        print("  introuvable :", key, needle[:60])

    for lvl, hid, n, t in heads:
        locate(hid, n + t)
    for i, t in enumerate(figs, 1):
        locate(f"fig{i}", f"Figure {i}.")
    for i, t in enumerate(tabs, 1):
        locate(f"tab{i}", f"Tableau {i}.")
    return pages


def main():
    src = SRC.read_text(encoding="utf-8")
    html1, heads, figs, tabs = prepare(src, {})
    render(html1, PASS1)
    pages = find_pages(PASS1, heads, figs, tabs)
    html2, *_ = prepare(src, pages)
    render(html2, OUT)
    check = find_pages(OUT, heads, figs, tabs)
    if check != pages:
        print("  numéros de page décalés, 3e passe")
        html3, *_ = prepare(src, check)
        render(html3, OUT)
        pages = check
    doc = fitz.open(OUT)
    doc.set_toc([[lvl, (n + " " if n else "") + t, pages.get(hid, 1)] for lvl, hid, n, t in heads])
    doc.set_metadata({
        "title": "BikeFlow : rapport de projet",
        "author": "Safaa Hassani, Ayoub Lafdaigui",
        "subject": "Processus décisionnel Big Data, EMSI 2026-2027 (encadrante : Mme Soukaina Gouraguine)",
        "keywords": "Big Data, Lambda, Kafka Connect, Delta Lake, Spark, MLlib, Airflow, MLflow, Superset, Grafana, RGPD",
    })
    doc.save(str(OUT) + ".tmp", garbage=3, deflate=True)
    doc.close()
    Path(str(OUT) + ".tmp").replace(OUT)
    print(f"{OUT.name} : {fitz.open(OUT).page_count} pages, {len(figs)} figures, {len(tabs)} tableaux")


if __name__ == "__main__":
    sys.exit(main())
