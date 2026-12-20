# Sources des livrables

Ce dossier permet de régénérer les quatre livrables à partir des captures réelles du projet.

| Fichier | Rôle |
|---|---|
| `report/report.html` | texte, tableaux et schémas du rapport (page A4, une section par chapitre) |
| `build_report.py` | numérote figures et tableaux, construit le sommaire, rend le PDF avec Chrome (2 passes), ajoute signets et métadonnées |
| `build_deck.js` | génère la présentation de 14 diapositives (pptxgenjs, thème, mises en page, notes d'orateur) |
| `animate.py` | ajoute les transitions en fondu et les apparitions en cascade |
| `apply_theme.js` | écrit les couleurs du thème dans le fichier PowerPoint |
| `build_demo.py` | met en page `docs/DEMO.md` en PDF (guide de démonstration) |
| `build_fiche.py` | produit la fiche de contribution : `docs/FICHE_CONTRIBUTION.md` et sa version PDF à signer |
| `render_pdf.js` | rendu HTML → PDF avec Chrome (playwright-core) |
| `img/`, `assets/` | captures des interfaces (décembre 2026) et logo officiel de l'EMSI |

Prérequis : Node.js, Python avec `pymupdf lxml markdown`, Google Chrome installé
(chemin attendu par `render_pdf.js` : `C:/Program Files/Google/Chrome/Application/chrome.exe`).

```powershell
cd docs/livrables/sources
npm install
pip install pymupdf lxml markdown
python build_report.py ../01_Rapport/BikeFlow_Rapport.pdf
node build_deck.js raw.pptx
python animate.py raw.pptx ../02_Presentation/BikeFlow_Soutenance.pptx
python build_demo.py       # -> ../03_Demonstration/BikeFlow_Guide_Demonstration.pdf
python build_fiche.py      # -> ../04_Fiche_contribution/BikeFlow_Fiche_Contribution.pdf et docs/FICHE_CONTRIBUTION.md
```

`raw.pptx` est un fichier intermédiaire (non versionné). La fiche de contribution présente une **répartition proposée** :
les deux étudiants la vérifient et la corrigent dans `build_fiche.py` avant de la signer.
