"""Guide de démonstration : docs/DEMO.md -> PDF A4, même charte que le rapport.

Usage : python build_demo.py [--repo DOSSIER_DU_DEPOT] [--out FICHIER.pdf]
Les captures sont prises dans img/ (versions recadrées) ou, à défaut, dans docs/livrables/captures/.
"""
import argparse
import html
import re
import subprocess
from pathlib import Path

import fitz  # PyMuPDF
import markdown

HERE = Path(__file__).resolve().parent
NB = "\u00a0"
CROPS = {"mlflow_run": "mlflow_run_crop", "catalog": "catalog_crop"}

CSS = """
:root{--ink:#0B1F24;--deep:#12343B;--green:#0E9F6E;--slate:#64748B;--mint:#E7F5EF;--peach:#FEF1E7;--sky:#EEF4F8;--line:#DCE5E2;--muted:#55656D}
@page{size:A4;margin:15mm 16mm 17mm 16mm;
  @bottom-left{content:"BikeFlow · Guide de démonstration · EMSI 2026–2027";font-family:Calibri,sans-serif;font-size:8.5pt;color:#64748B}
  @bottom-right{content:counter(page) " / " counter(pages);font-family:Calibri,sans-serif;font-size:8.5pt;color:#64748B}}
html{font-family:Calibri,sans-serif;font-size:10.3pt;color:var(--ink);line-height:1.36;-webkit-print-color-adjust:exact;print-color-adjust:exact}
body{margin:0}
.head{display:grid;grid-template-columns:40mm 1fr;gap:7mm;align-items:center;background:var(--sky);border-radius:3mm;padding:5mm 6mm;margin:0 0 5mm}
.head img{width:40mm;height:auto;display:block}
.head .k{font-size:8.6pt;letter-spacing:.06em;color:var(--green);font-weight:700}
.head .t{font-family:"Century Gothic",sans-serif;font-weight:700;font-size:21pt;line-height:1.12;margin:1mm 0}
.head .s{font-size:10.4pt;color:var(--deep)}
.head .m{font-size:9.4pt;color:var(--muted);margin-top:2mm;line-height:1.4}
h2{font-family:"Century Gothic",sans-serif;font-size:13.5pt;color:var(--deep);margin:6mm 0 2.4mm;break-after:avoid}
p{margin:0 0 2.4mm}
p:has(+ pre),p:has(+ figure){break-after:avoid}
ul,ol{margin:0 0 2.6mm;padding-left:5.5mm}
li{margin:0 0 1mm}
li::marker{color:var(--green);font-weight:700}
strong{color:var(--deep)}
code{font-family:Consolas,monospace;font-size:8.6pt;background:#EEF3F1;padding:0.1mm 0.9mm;border-radius:1mm}
pre{border-radius:2.5mm;padding:2.8mm 3.6mm;margin:0 0 3mm;font-size:8pt;line-height:1.3;white-space:pre-wrap;word-break:break-word;break-inside:avoid}
pre code{background:none;padding:0;color:inherit;font-size:inherit}
pre.cmd{background:#0F2A30;color:#E6F1EE}
pre.out{background:#F2F6F4;color:var(--ink);border:0.25mm solid var(--line)}
table{width:100%;border-collapse:collapse;margin:1mm 0 3.5mm;font-size:9pt}
th{background:var(--deep);color:#fff;text-align:left;padding:1.4mm 2mm;font-weight:700;vertical-align:bottom}
td{padding:1.3mm 2mm;border-bottom:0.25mm solid var(--line);vertical-align:top}
tr{break-inside:avoid}
blockquote{margin:0 0 3mm;background:var(--peach);border-radius:2.5mm;padding:2.6mm 4mm}
blockquote p{margin:0}
figure{margin:1mm 0 4mm;break-inside:avoid}
figure img{display:block;max-width:100%;max-height:100mm;margin:0 auto;border:0.3mm solid var(--line);border-radius:2mm}
figcaption{font-size:9pt;color:var(--muted);text-align:center;margin-top:1.5mm}
"""


def french_typo(text: str) -> str:
    text = re.sub(r" ([;:?!%»])", NB + r"\1", text)
    text = re.sub(r"(«) ", r"\1" + NB, text)
    text = re.sub(r"(\d) (?=\d{3}\b)", r"\1" + NB, text)
    text = re.sub(r"(\d) (min|s|h|Go|Mo|M|jours|stations|lignes|tâches)\b", r"\1" + NB + r"\2", text)
    text = re.sub(r"\b(Mme|n°) ", r"\1" + NB, text)
    return text


def typo_outside_code(body: str) -> str:
    parts = re.split(r"(<pre.*?</pre>|<code>.*?</code>)", body, flags=re.S)
    for i in range(0, len(parts), 2):
        parts[i] = re.sub(r"(^|>)([^<]+)", lambda m: m.group(1) + french_typo(m.group(2)), parts[i])
    return "".join(parts)


def image_path(src: str, repo: Path) -> str:
    name = Path(src).stem
    for cand in (HERE / "img" / f"{CROPS.get(name, name)}.png", repo / "docs" / src):
        if cand.exists():
            return cand.resolve().as_uri()
    raise FileNotFoundError(src)


def build_html(md_text: str, repo: Path) -> tuple[str, list[str]]:
    lines = md_text.splitlines()
    lines = [l for l in lines[1:] if not l.startswith("Projet « Processus")]  # titre et auteurs : remplacés par l'en-tête
    body = markdown.markdown("\n".join(lines), extensions=["tables", "fenced_code", "sane_lists"])
    body = body.replace('<pre><code class="language-powershell">', '<pre class="cmd"><code>')
    body = body.replace('<pre><code class="language-text">', '<pre class="out"><code>')
    body = re.sub(r'<a href="(?!https?:)[^"]*">(.*?)</a>', r"\1", body)
    body = re.sub(
        r'<p><img alt="([^"]*)" src="([^"]+)" ?/?></p>',
        lambda m: f'<figure><img src="{image_path(m.group(2), repo)}" alt="{m.group(1)}"><figcaption>{m.group(1)}</figcaption></figure>',
        body,
    )
    body = typo_outside_code(body)
    titles = [html.unescape(re.sub(r"<[^>]+>", "", t)) for t in re.findall(r"<h2>(.*?)</h2>", body)]
    logo = (HERE / "assets" / "emsi_logo.png").resolve().as_uri()
    head = (
        f'<div class="head"><img src="{logo}" alt="Logo de l\'EMSI"><div>'
        '<div class="k">BIKEFLOW · PROCESSUS DÉCISIONNEL BIG DATA · 2026–2027</div>'
        '<div class="t">Guide de démonstration</div>'
        '<div class="s">Prévoir la disponibilité des vélos en libre-service à +30 et +60 minutes</div>'
        f'<div class="m">Réalisé par Safaa HASSANI et Ayoub LAFDAIGUI<br>Encadré par Mme{NB}Soukaina GOURAGUINE<br>'
        "École Marocaine des Sciences de l'Ingénieur (EMSI) · Décembre 2026</div></div></div>"
    )
    doc = (
        '<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">'
        f"<title>BikeFlow : guide de démonstration</title><style>{CSS}</style></head><body>{head}{body}</body></html>"
    )
    return doc, titles


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", type=Path, default=HERE.parents[2])
    ap.add_argument("--out", type=Path)
    a = ap.parse_args()
    out = a.out or a.repo / "docs" / "livrables" / "03_Demonstration" / "BikeFlow_Guide_Demonstration.pdf"
    out.parent.mkdir(parents=True, exist_ok=True)
    doc_html, titles = build_html((a.repo / "docs" / "DEMO.md").read_text(encoding="utf-8"), a.repo)
    tmp = HERE / "_demo_build.html"
    tmp.write_text(doc_html, encoding="utf-8")
    subprocess.run(["node", str(HERE / "render_pdf.js"), str(tmp), str(out)], check=True, cwd=HERE)
    tmp.unlink()
    pdf = fitz.open(out)
    norm = [re.sub(r"\s+", "", p.get_text("text")) for p in pdf]
    toc, start = [], 0
    for t in titles:
        needle = re.sub(r"\s+", "", t)[:30]
        for i in range(start, len(norm)):
            if needle in norm[i]:
                toc.append([1, t, i + 1])
                start = i
                break
        else:
            print("  titre introuvable :", t)
    pdf.set_toc(toc)
    pdf.set_metadata({
        "title": "BikeFlow : guide de démonstration",
        "author": "Safaa Hassani, Ayoub Lafdaigui",
        "subject": "Processus décisionnel Big Data, EMSI 2026-2027 (encadrante : Mme Soukaina Gouraguine)",
    })
    pdf.save(str(out) + ".tmp", garbage=3, deflate=True)
    pdf.close()
    Path(str(out) + ".tmp").replace(out)
    print(f"{out.name} : {fitz.open(out).page_count} pages, {len(toc)} signets")


if __name__ == "__main__":
    main()
