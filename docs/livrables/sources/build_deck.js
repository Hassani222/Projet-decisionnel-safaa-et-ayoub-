// Soutenance BikeFlow : 14 diapositives (pptxgenjs). Les animations et transitions sont ajoutées ensuite par animate.py.
const pptxgen = require("pptxgenjs");
const React = require("react");
const ReactDOMServer = require("react-dom/server");
const lu = require("react-icons/lu");
const sharp = require("sharp");
const path = require("path");
const { applyTheme } = require("./apply_theme.js");

const OUT = process.argv[2] || "BikeFlow_Soutenance.pptx";
const IMG = (f) => path.join(__dirname, "img", f);
const LOGO = path.join(__dirname, "assets", "emsi_logo.png");
const LOGO_R = 704 / 179; // proportions du logo officiel : jamais déformé

const THEME = {
  name: "BikeFlow EMSI",
  headFontFace: "Century Gothic",
  bodyFontFace: "Calibri",
  colors: {
    dk1: "0B1F24", lt1: "FFFFFF", dk2: "12343B", lt2: "EEF5F2",
    accent1: "0E9F6E", accent2: "F97316", accent3: "0EA5B7", accent4: "64748B", accent5: "FACC15", accent6: "E11D48",
    hlink: "0E9F6E", folHlink: "12343B",
  },
};

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13,333 x 7,5 pouces
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.author = "Safaa HASSANI, Ayoub LAFDAIGUI";
pres.company = "EMSI";
pres.title = "BikeFlow : soutenance";
pres.subject = "Processus décisionnel Big Data";

const C = pres.SchemeColor;
const K = { ink: C.text1, deep: C.text2, white: C.background1, mint: C.background2, green: C.accent1, orange: C.accent2, slate: C.accent4 };
// teintes (hex : pptxgenjs ne sait pas éclaircir une couleur du thème)
const T = { greenLight: "34D399", greenTint: "E7F6EF", orangeTint: "FFF1E6", slateTint: "F1F5F9", line: "E2E8F0", muted: "64748B", mutedDark: "94A3B8", soft: "CBD5E1", wheel: "1E4A52" };
const HEAD = "+mj-lt";

const dims = {};
const icons = {};
async function prep() {
  for (const f of ["superset_dashboard.png", "grafana_dashboard.png", "airflow_graph.png", "superset_chart_6.png", "catalog_crop.png"]) {
    const m = await sharp(IMG(f)).metadata();
    dims[f] = m.width / m.height;
  }
  const need = {
    white: ["LuBike", "LuRadio", "LuFileSpreadsheet", "LuShieldCheck", "LuBrainCircuit", "LuLayoutDashboard", "LuDatabase", "LuCpu",
      "LuWorkflow", "LuFilter", "LuRefreshCw", "LuFlaskConical", "LuCheck", "LuTriangleAlert", "LuRocket", "LuCircleHelp", "LuBan",
      "LuSquareParking", "LuContainer", "LuActivity", "LuMonitor", "LuSlidersHorizontal", "LuSplit", "LuEyeOff", "LuKeyRound",
      "LuUserCheck", "LuUsers", "LuTrash2", "LuClock", "LuLock"],
  };
  for (const n of need.white) icons[n] = await iconPng(n, "FFFFFF");
  icons.check_green = await iconPng("LuCircleCheck", "0E9F6E");
}
async function iconPng(name, hex) {
  let svg = ReactDOMServer.renderToStaticMarkup(React.createElement(lu[name], { size: 256 }));
  svg = svg.replace(/currentColor/g, "#" + hex);
  const buf = await sharp(Buffer.from(svg)).png().toBuffer();
  return "image/png;base64," + buf.toString("base64");
}

// ---------------------------------------------------------------- briques graphiques
const shadow = () => ({ type: "outer", color: "0B1F24", opacity: 0.16, blur: 10, offset: 3, angle: 90 });
function box(s, x, y, w, h, o = {}) {
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, {
    x, y, w, h, rectRadius: o.r ?? 0.12, fill: { color: o.fill ?? K.white, transparency: o.transparency ?? 0 },
    line: o.line ? { color: o.line, width: o.lw ?? 1 } : { type: "none" }, shadow: o.shadow ? shadow() : undefined, objectName: o.name,
  });
}
const fr = (v) => String(v).replace(/ ([;:?!%])/g, "\u00A0$1").replace(/(\d) (?=\d{3}\b)/g, "$1\u00A0").replace(/(\d) (M|min|s|Go|h)\b/g, "$1\u00A0$2").replace(/(\d) \/ (\d)/g, "$1\u00A0/\u00A0$2");
function text(s, t, x, y, w, h, o = {}) {
  t = Array.isArray(t) ? t.map((r) => ({ ...r, text: fr(r.text) })) : fr(t);
  s.addText(t, { x, y, w, h, isTextBox: true, margin: o.margin ?? 0, valign: o.valign ?? "top", fontSize: o.size ?? 14,
    color: o.color ?? K.ink, bold: o.bold, align: o.align ?? "left", fontFace: o.font, objectName: o.name,
    paraSpaceAfter: o.psa, charSpacing: o.cs, italic: o.italic, lineSpacingMultiple: o.lsm });
}
function iconCircle(s, icon, x, y, d, fill, name) {
  s.addShape(pres.shapes.OVAL, { x, y, w: d, h: d, fill: { color: fill }, line: { type: "none" }, objectName: name ? name + "_c" : undefined });
  const p = d * 0.24;
  s.addImage({ data: icons[icon], x: x + p, y: y + p, w: d - 2 * p, h: d - 2 * p, objectName: name ? name + "_i" : undefined });
}
function numCircle(s, n, x, y, d, fill, name, size = 16) {
  s.addText(String(n), { shape: pres.shapes.OVAL, x, y, w: d, h: d, fill: { color: fill }, line: { type: "none" }, color: K.white,
    bold: true, fontSize: size, align: "center", valign: "middle", margin: 0, objectName: name });
}
// capture d'écran dans un cadre blanc arrondi et ombré (motif commun à tout le support)
function shot(s, file, x, y, w, name, o = {}) {
  const pad = o.pad ?? 0.06;
  const iw = w - 2 * pad;
  const ih = iw / dims[file];
  box(s, x, y, w, ih + 2 * pad, { fill: o.frame ?? K.white, shadow: true, r: 0.08, name: name + "_f", line: o.line });
  s.addImage({ path: IMG(file), x: x + pad, y: y + pad, w: iw, h: ih, objectName: name + "_p", altText: o.alt });
  return { x: x + pad, y: y + pad, w: iw, h: ih, bottom: y + ih + 2 * pad };
}
function arrow(s, x, y, w, h, name, o = {}) {
  s.addShape(pres.shapes.LINE, { x, y, w, h, line: { color: o.color ?? T.muted, width: o.width ?? 1.75, endArrowType: o.begin ? undefined : "triangle",
    beginArrowType: o.begin ? "triangle" : undefined }, objectName: name });
}
function logoCard(s, x, y, w, name) {
  const lw = w - 0.24, lh = lw / LOGO_R;
  box(s, x, y, w, lh + 0.18, { fill: K.white, r: 0.1, name: name + "_bg" });
  s.addImage({ path: LOGO, x: x + 0.12, y: y + 0.09, w: lw, h: lh, objectName: name, altText: "Logo EMSI" });
}
function wheels(s) { // deux roues : motif discret des diapositives sombres
  s.addShape(pres.shapes.OVAL, { x: 7.1, y: 0.75, w: 4.3, h: 4.3, fill: { type: "none" }, line: { color: T.wheel, width: 2.5 } });
  s.addShape(pres.shapes.OVAL, { x: 9.35, y: 2.55, w: 3.6, h: 3.6, fill: { type: "none" }, line: { color: T.wheel, width: 2.5 } });
}

// ---------------------------------------------------------------- dispositions (layouts)
const LOGO_FOOT_W = 1.42;
pres.defineSlideMaster({
  title: "BF_TITLE",
  background: { color: THEME.colors.dk1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 2.42, w: 6.6, h: 1.05, fontFace: THEME.headFontFace, fontSize: 60,
      bold: true, color: K.white, margin: 0, valign: "middle", align: "left" }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "BF_CONTENT",
  background: { color: THEME.colors.lt1 },
  margin: [0.5, 0.6, 0.6, 0.6],
  objects: [
    { image: { x: 0.6, y: 6.92, w: LOGO_FOOT_W, h: LOGO_FOOT_W / LOGO_R, path: LOGO, altText: "Logo EMSI" } },
    { text: { text: "BikeFlow  ·  Processus décisionnel Big Data", options: { x: 2.2, y: 6.93, w: 7, h: 0.34, fontFace: THEME.bodyFontFace,
      fontSize: 10, color: T.muted, margin: 0, valign: "middle" } } },
    { placeholder: { options: { name: "kicker", type: "body", x: 0.6, y: 0.36, w: 9, h: 0.3, fontFace: THEME.bodyFontFace, fontSize: 13, bold: true,
      color: K.green, margin: 0, valign: "middle" }, text: "" } },
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.66, w: 12.13, h: 0.8, fontFace: THEME.headFontFace, fontSize: 36,
      bold: true, color: K.ink, margin: 0, valign: "middle", align: "left" }, text: "" } },
  ],
  slideNumber: { x: 12.13, y: 6.93, w: 0.6, h: 0.34, fontFace: THEME.bodyFontFace, fontSize: 10, color: T.muted, align: "right" },
});
pres.defineSlideMaster({
  title: "BF_DARK",
  background: { color: THEME.colors.dk1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.55, w: 7, h: 0.9, fontFace: THEME.headFontFace, fontSize: 40,
      bold: true, color: K.white, margin: 0, valign: "middle", align: "left" }, text: "" } },
  ],
  slideNumber: { x: 12.13, y: 6.93, w: 0.6, h: 0.34, fontFace: THEME.bodyFontFace, fontSize: 10, color: T.mutedDark, align: "right" },
});

function content(section, kicker, title) {
  const s = pres.addSlide({ masterName: "BF_CONTENT", sectionTitle: section });
  s.addText(kicker, { placeholder: "kicker", bullet: false });
  s.addText(fr(title), { placeholder: "title" });
  return s;
}

// ================================================================ diapositives
function slide1() {
  pres.addSection({ title: "Introduction" });
  const s = pres.addSlide({ masterName: "BF_TITLE", sectionTitle: "Introduction" });
  wheels(s);
  logoCard(s, 0.6, 0.55, 3.3, "a1_logo");
  text(s, "PROCESSUS DÉCISIONNEL  ·  BIG DATA", 0.6, 2.0, 6.6, 0.35, { size: 13, bold: true, color: T.greenLight, cs: 2, name: "a1_kicker" });
  s.addText("BikeFlow", { placeholder: "title" });
  text(s, "Prévoir la disponibilité des vélos en libre-service, 30 et 60 minutes à l'avance", 0.6, 3.55, 6.3, 0.9,
    { size: 20, color: T.soft, name: "a2_sub" });
  text(s, "RÉALISÉ PAR", 0.6, 4.85, 3.0, 0.3, { size: 11, bold: true, color: T.greenLight, cs: 2, name: "a3_lab1" });
  text(s, [{ text: "Safaa HASSANI", options: { breakLine: true } }, { text: "Ayoub LAFDAIGUI" }], 0.6, 5.18, 3.1, 0.75,
    { size: 17, color: K.white, name: "a3_names" });
  text(s, "ENCADRÉ PAR", 3.85, 4.85, 3.4, 0.3, { size: 11, bold: true, color: T.greenLight, cs: 2, name: "a3_lab2" });
  text(s, "Mme Soukaina GOURAGUINE", 3.85, 5.18, 3.4, 0.4, { size: 17, color: K.white, name: "a3_sup" });
  text(s, "École Marocaine des Sciences de l'Ingénieur  ·  Année universitaire 2026 – 2027", 0.6, 6.62, 7.0, 0.3,
    { size: 11, color: T.mutedDark, name: "a3_year" });
  shot(s, "grafana_dashboard.png", 7.3, 0.95, 5.3, "a4_graf", { frame: "1F2A30", alt: "Tableau de bord Grafana du projet" });
  shot(s, "superset_dashboard.png", 8.28, 3.35, 4.45, "a5_sup", { alt: "Tableau de bord Superset du projet" });
  s.addNotes(
    "Bonjour. Nous sommes Safaa Hassani et Ayoub Lafdaigui, et nous présentons BikeFlow, notre projet de processus décisionnel Big Data, encadré par Madame Soukaina Gouraguine.\n" +
    "BikeFlow prévoit le nombre de vélos disponibles dans les stations de vélos en libre-service de New York, 30 et 60 minutes à l'avance.\n" +
    "À droite, ce sont les deux vrais tableaux de bord du projet : Grafana pour le suivi en temps réel, Superset pour le pilotage.");
}

function slide2() {
  const s = content("Introduction", "01  ·  CONTEXTE", "Le vélo en libre-service à New York");
  const rows = [
    ["LuBike", "Citi Bike", "Le réseau de vélos en libre-service de New York."],
    ["LuRadio", "Des données ouvertes en temps réel", "Chaque station publie son état (flux GBFS) : vélos et bornes libres."],
    ["LuFileSpreadsheet", "Un historique public", "Les trajets passés sont publiés chaque mois en fichiers CSV."],
  ];
  rows.forEach(([ic, t, d], i) => {
    const y = 1.85 + i * 1.5;
    iconCircle(s, ic, 0.6, y, 0.78, K.green, `a${i + 1}_r`);
    text(s, t, 1.62, y - 0.02, 4.6, 0.42, { size: 19, bold: true, name: `a${i + 1}_t` });
    text(s, d, 1.62, y + 0.42, 4.6, 0.75, { size: 15, color: K.deep, name: `a${i + 1}_d` });
  });
  const stats = [["2 521", "stations réelles suivies en direct"], ["5 min", "entre deux relevés d'une même station"], ["8,87 M", "trajets réels traités par la chaîne batch"]];
  stats.forEach(([n, l], i) => {
    const y = 1.75 + i * 1.6;
    box(s, 6.85, y, 5.88, 1.38, { fill: T.greenTint, name: `a${i + 4}_b` });
    text(s, n, 7.15, y, 2.55, 1.38, { size: 40, bold: true, color: K.green, font: HEAD, valign: "middle", name: `a${i + 4}_n` });
    text(s, l, 9.75, y, 2.8, 1.38, { size: 16, color: K.ink, valign: "middle", name: `a${i + 4}_l` });
  });
  text(s, "Sources : flux GBFS de Citi Bike, fichiers de trajets publics, API Open-Meteo. Chiffres relevés dans notre base le 20/12/2026.",
    0.6, 6.5, 12.1, 0.3, { size: 11, color: T.muted, name: "a7_src" });
  s.addNotes(
    "Notre terrain, c'est Citi Bike, le réseau de vélos en libre-service de New York.\n" +
    "Chaque station publie son état en temps réel dans un format ouvert, le GBFS : combien de vélos et combien de bornes libres. Nous le lisons toutes les 5 minutes.\n" +
    "En plus, Citi Bike publie l'historique des trajets chaque mois. Notre chaîne batch en a traité 8,87 millions.\n" +
    "Au moment de nos mesures, nous suivions 2 521 stations réelles.");
}

function slide3() {
  const s = content("Introduction", "02  ·  PROBLÉMATIQUE", "Stations vides, stations pleines");
  const cards = [
    [0.6, T.orangeTint, K.orange, "LuBan", "Station vide", "Aucun vélo à prendre : l'usager repart à pied ou cherche une autre station."],
    [6.83, T.slateTint, K.deep, "LuSquareParking", "Station pleine", "Aucune borne libre : impossible de rendre son vélo, il faut aller plus loin."],
  ];
  cards.forEach(([x, tint, col, ic, t, d], i) => {
    box(s, x, 1.75, 5.9, 2.0, { fill: tint, name: `a${i + 1}_b` });
    iconCircle(s, ic, x + 0.35, 2.05, 0.8, col, `a${i + 1}_ic`);
    text(s, t, x + 1.4, 2.08, 4.2, 0.5, { size: 22, bold: true, font: HEAD, name: `a${i + 1}_t` });
    text(s, d, x + 1.4, 2.62, 4.25, 1.2, { size: 16, color: K.deep, name: `a${i + 1}_d` });
  });
  text(s, "17 %", 0.6, 4.05, 2.3, 1.1, { size: 54, bold: true, color: K.orange, font: HEAD, valign: "middle", name: "a3_n" });
  text(s, "des stations réelles étaient vides ou pleines le 19 décembre vers 21 h (heure de New York) : 253 vides et 181 pleines sur 2 521.",
    3.0, 4.05, 9.7, 1.1, { size: 17, color: K.ink, valign: "middle", name: "a3_l" });
  box(s, 0.6, 5.5, 12.13, 0.95, { fill: K.deep, name: "a4_q" });
  iconCircle(s, "LuCircleHelp", 0.85, 5.67, 0.6, K.green, "a4_qi");
  text(s, "Peut-on prévoir, 30 à 60 minutes à l'avance, qu'une station va se vider ou se remplir ?", 1.65, 5.5, 10.9, 0.95,
    { size: 19, bold: true, color: K.white, valign: "middle", name: "a4_qt" });
  s.addNotes(
    "Le problème est simple : une station vide, l'usager ne trouve pas de vélo ; une station pleine, il ne peut pas rendre le sien.\n" +
    "Ce n'est pas rare : un soir de décembre, 17 % des stations réelles étaient dans l'un des deux cas.\n" +
    "Aujourd'hui, l'opérateur réagit après coup avec des camions. Notre question : peut-on le prévoir 30 à 60 minutes avant, pour agir à temps ?");
}

function slide4() {
  pres.addSection({ title: "Démarche" });
  const s = content("Démarche", "03  ·  OBJECTIFS", "Quatre objectifs");
  const items = [
    ["LuRadio", "Collecter en continu", "Lire l'état de toutes les stations toutes les 5 minutes, avec Kafka Connect."],
    ["LuShieldCheck", "Fiabiliser les données", "Un lakehouse Delta Lake en trois couches, contrôlé par Great Expectations."],
    ["LuBrainCircuit", "Prévoir", "Un modèle Spark MLlib qui estime le nombre de vélos à +30 et +60 min."],
    ["LuLayoutDashboard", "Restituer et protéger", "Des tableaux de bord Superset et Grafana, et des données personnelles protégées."],
  ];
  items.forEach(([ic, t, d], i) => {
    const x = 0.6 + i * 3.093;
    box(s, x, 1.8, 2.85, 4.0, { fill: K.white, line: T.line, shadow: true, name: `a${i + 1}_b` });
    text(s, `0${i + 1}`, x + 1.75, 1.95, 0.9, 0.6, { size: 30, bold: true, color: T.line, font: HEAD, align: "right", name: `a${i + 1}_n` });
    iconCircle(s, ic, x + 0.3, 2.1, 0.85, K.green, `a${i + 1}_i`);
    text(s, t, x + 0.3, 3.25, 2.3, 0.85, { size: 19, bold: true, font: HEAD, name: `a${i + 1}_t` });
    text(s, d, x + 0.3, 4.15, 2.3, 1.9, { size: 15, color: K.deep, name: `a${i + 1}_d` });
  });
  s.addNotes(
    "Nous nous sommes fixé quatre objectifs.\n" +
    "Un : collecter les données en continu, sans écrire de code d'appel à l'API, grâce à Kafka Connect.\n" +
    "Deux : garantir des données fiables, avec un lakehouse en trois couches et des contrôles qualité automatiques.\n" +
    "Trois : prévoir le nombre de vélos à 30 et 60 minutes avec Spark MLlib.\n" +
    "Quatre : présenter les résultats dans des tableaux de bord, tout en respectant le RGPD.");
}

function slide5() {
  const s = content("Démarche", "04  ·  EXIGENCES", "Exigences et fonctionnalités");
  const req = [
    ["Ingestion en flux", "Kafka Connect (source HTTP) vers Kafka"],
    ["Lakehouse et qualité", "Delta Lake Bronze / Silver / Gold, Great Expectations"],
    ["Cube analytique", "Spark SQL : station × heure × météo × quartier"],
    ["Machine learning", "Spark MLlib (GBT), variables de temps, de stock et de météo"],
    ["Orchestration et MLOps", "DAG Airflow de 12 tâches, suivi dans MLflow"],
    ["Visualisation", "Superset pour le métier, Grafana pour le temps réel"],
    ["Gouvernance et RGPD", "Catalogue, comptes séparés, pseudonymisation, effacement"],
    ["Architecture", "Lambda : un chemin temps réel et un chemin batch"],
  ];
  req.forEach(([t, d], i) => {
    const col = i % 4, row = Math.floor(i / 4);
    const x = 0.6 + col * 3.093, y = 1.75 + row * 2.2;
    box(s, x, y, 2.85, 1.98, { fill: T.slateTint, name: `a${row + 1}_b${i}` });
    s.addImage({ data: icons.check_green, x: x + 0.25, y: y + 0.25, w: 0.42, h: 0.42, objectName: `a${row + 1}_c${i}` });
    text(s, t, x + 0.25, y + 0.78, 2.4, 0.4, { size: 16, bold: true, name: `a${row + 1}_t${i}` });
    text(s, d, x + 0.25, y + 1.17, 2.45, 0.75, { size: 14, color: K.deep, name: `a${row + 1}_d${i}` });
  });
  iconCircle(s, "LuContainer", 0.6, 6.25, 0.48, K.deep, "a3_dc");
  text(s, "Les 16 services tournent avec Docker Compose sur un seul ordinateur portable.", 1.25, 6.25, 11, 0.48,
    { size: 15, color: K.ink, valign: "middle", name: "a3_dt" });
  s.addNotes(
    "Voici les huit exigences du cahier des charges et ce que nous avons mis en place pour chacune.\n" +
    "Toutes ont été exécutées et vérifiées sur notre machine : ingestion par Kafka Connect, lakehouse Delta contrôlé, cube Spark SQL, modèle MLlib, DAG Airflow avec MLflow, Superset et Grafana, gouvernance RGPD et architecture Lambda.\n" +
    "Tout tient dans Docker Compose, sur un seul ordinateur.");
}

function slide6() {
  const s = content("Démarche", "05  ·  OUTILS", "Technologies utilisées");
  const cols = [
    ["LuRadio", "Ingestion", [["Apache Kafka 3.8", "transport des messages"], ["Kafka Connect", "lecture de l'API sans code"], ["Collecteur Python", "météo Open-Meteo"]]],
    ["LuDatabase", "Stockage", [["Delta Lake 3.2", "lakehouse transactionnel"], ["Great Expectations", "contrôles qualité"], ["PostgreSQL 16", "base de service"]]],
    ["LuCpu", "Calcul et ML", [["Apache Spark 3.5", "flux et batch"], ["Spark MLlib", "modèle GBT"], ["MLflow 2.17", "suivi des modèles"]]],
    ["LuWorkflow", "Orchestration", [["Apache Airflow 2.10", "DAG quotidien"], ["Docker Compose", "16 services"], ["WSL 2", "Docker sous Windows"]]],
    ["LuLayoutDashboard", "Restitution", [["Apache Superset 4.0", "tableau de bord métier"], ["Grafana 11.2", "monitoring temps réel"], ["Kafka UI", "inspection des topics"]]],
  ];
  cols.forEach(([ic, head, tools], i) => {
    const x = 0.6 + i * 2.457, w = 2.3;
    box(s, x, 1.75, w, 0.8, { fill: K.deep, name: `a${i + 1}_h` });
    s.addImage({ data: icons[ic], x: x + 0.18, y: 1.94, w: 0.42, h: 0.42, objectName: `a${i + 1}_hi` });
    text(s, head, x + 0.7, 1.75, w - 0.8, 0.8, { size: 15, bold: true, color: K.white, valign: "middle", name: `a${i + 1}_ht` });
    tools.forEach(([n, r], j) => {
      const y = 2.75 + j * 1.25;
      box(s, x, y, w, 1.08, { fill: K.mint, name: `a${i + 1}_tb${j}` });
      text(s, n, x + 0.2, y + 0.14, w - 0.3, 0.42, { size: 15, bold: true, name: `a${i + 1}_tn${j}` });
      text(s, r, x + 0.2, y + 0.56, w - 0.3, 0.4, { size: 12, color: T.muted, name: `a${i + 1}_tr${j}` });
    });
  });
  text(s, "Tous les outils sont libres (open source) ; les versions sont fixées dans les images Docker.", 0.6, 6.5, 12.1, 0.3,
    { size: 12, color: T.muted, name: "a6_n" });
  s.addNotes(
    "Nos outils sont rangés par rôle, de gauche à droite, dans l'ordre où la donnée les traverse.\n" +
    "Kafka et Kafka Connect pour l'ingestion ; Delta Lake, Great Expectations et PostgreSQL pour le stockage et la qualité ; Spark, MLlib et MLflow pour le calcul et le machine learning ; Airflow et Docker pour l'orchestration ; Superset et Grafana pour la restitution.\n" +
    "Tous sont open source, et les versions sont fixées pour que le projet se relance à l'identique.");
}

function slide7() {
  pres.addSection({ title: "Réalisation" });
  const s = content("Réalisation", "06  ·  ARCHITECTURE", "Architecture Lambda en médaillon");
  // bandes des deux chemins
  box(s, 0.6, 1.7, 4.3, 2.2, { fill: T.greenTint, r: 0.08, name: "a1_band" });
  text(s, "CHEMIN TEMPS RÉEL (speed)", 0.75, 1.76, 4, 0.3, { size: 12, bold: true, color: K.green, cs: 1, name: "a1_bl" });
  box(s, 0.6, 4.1, 4.3, 2.15, { fill: T.orangeTint, r: 0.08, name: "a2_band" });
  text(s, "CHEMIN HISTORIQUE (batch)", 0.75, 4.16, 4, 0.3, { size: 12, bold: true, color: K.orange, cs: 1, name: "a2_bl" });
  const node = (t, sub, x, y, w, h, name, o = {}) => {
    box(s, x, y, w, h, { fill: o.fill ?? K.white, line: o.line ?? T.line, r: 0.08, name: name + "_b" });
    text(s, [{ text: t, options: { bold: true, fontSize: o.ts ?? 14, breakLine: !!sub } }, ...(sub ? [{ text: sub, options: { fontSize: 12, color: T.muted } }] : [])],
      x + 0.1, y, w - 0.2, h, { valign: "middle", align: "center", name: name + "_t" });
  };
  node("API GBFS", "stations, toutes les 5 min", 0.75, 2.15, 2.0, 0.78, "a1_gbfs");
  node("API Open-Meteo", "météo, toutes les 15 min", 0.75, 3.02, 2.0, 0.72, "a1_meteo");
  node("Kafka", "Connect (GBFS) et collecteur (météo)", 3.0, 2.15, 1.75, 1.59, "a1_kafka", { ts: 16 });
  node("CSV des trajets", "fichiers mensuels publics", 0.75, 4.55, 2.0, 0.78, "a2_csv");
  node("Météo archivée", "Open-Meteo", 0.75, 5.42, 2.0, 0.66, "a2_arch");
  node("Spark batch", "lancé par Airflow", 3.0, 4.55, 1.75, 1.53, "a2_spark", { ts: 16 });
  arrow(s, 2.75, 2.54, 0.25, 0, "a1_ar1"); arrow(s, 2.75, 3.38, 0.25, 0, "a1_ar2");
  arrow(s, 2.75, 4.94, 0.25, 0, "a2_ar1"); arrow(s, 2.75, 5.75, 0.25, 0, "a2_ar2");
  // lakehouse
  box(s, 5.15, 1.7, 4.3, 4.55, { fill: K.mint, r: 0.08, name: "a3_lake" });
  text(s, "LAKEHOUSE DELTA LAKE", 5.3, 1.78, 4, 0.3, { size: 12, bold: true, color: K.deep, cs: 1, name: "a3_lakel" });
  const layer = (t, d, x, fill, line, name) => {
    box(s, x, 2.2, 1.22, 3.85, { fill, line, r: 0.08, name: name + "_b" });
    text(s, t, x + 0.05, 2.32, 1.12, 0.4, { size: 16, bold: true, align: "center", font: HEAD, name: name + "_t" });
    text(s, d, x + 0.08, 2.8, 1.06, 3.1, { size: 12, color: K.deep, align: "center", name: name + "_d" });
  };
  layer("Bronze", "Messages bruts, tels que reçus.\n\nSans perte : on peut tout rejouer.", 5.33, "F6E9DA", "D9A86C", "a3_br");
  layer("Silver", "Données typées, sans doublon.\n\nContrôlées par Great Expectations ; les rejets vont en quarantaine.", 6.69, "E9EEF3", "A8B3C2", "a3_si");
  layer("Gold", "Cube station × heure × météo × quartier.\n\nAgrégats et prévisions.", 8.05, "FBF1CF", "D9B44A", "a3_go");
  arrow(s, 4.75, 2.94, 0.58, 0, "a3_in1", { color: K.green }); arrow(s, 4.75, 5.31, 0.58, 0, "a3_in2", { color: K.orange });
  arrow(s, 6.55, 4.13, 0.14, 0, "a3_l1"); arrow(s, 7.91, 4.13, 0.14, 0, "a3_l2");
  // service, ML, restitution
  node("PostgreSQL", "couche de service", 9.75, 2.55, 1.4, 1.35, "a4_pg");
  node("Spark MLlib + MLflow", "prévisions à +30 et +60 min", 9.75, 4.55, 2.98, 0.9, "a4_ml");
  arrow(s, 9.27, 3.22, 0.48, 0, "a4_a1"); arrow(s, 9.27, 5.0, 0.48, 0, "a4_a2");
  arrow(s, 10.45, 3.9, 0, 0.65, "a4_a3", { begin: true });
  node("Superset", "pilotage métier", 11.42, 2.1, 1.31, 0.92, "a5_ss", { fill: T.greenTint, line: "9FD9C2" });
  node("Grafana", "temps réel", 11.42, 3.15, 1.31, 0.92, "a5_gf", { fill: T.greenTint, line: "9FD9C2" });
  arrow(s, 11.15, 2.56, 0.27, 0, "a5_a1"); arrow(s, 11.15, 3.61, 0.27, 0, "a5_a2");
  box(s, 5.15, 6.38, 7.58, 0.42, { fill: K.deep, r: 0.08, name: "a6_af" });
  text(s, "Airflow orchestre le batch, l'entraînement, les prévisions et la publication (DAG de 12 tâches)", 5.3, 6.38, 7.3, 0.42,
    { size: 12, bold: true, color: K.white, valign: "middle", name: "a6_aft" });
  text(s, "Speed : Spark Structured Streaming, micro-lots de 10 à 15 s.", 0.6, 6.38, 4.4, 0.42, { size: 12, color: T.muted, valign: "middle", name: "a6_n" });
  s.addNotes(
    "Voici l'architecture. C'est une architecture Lambda : deux chemins qui se rejoignent.\n" +
    "En haut, le chemin temps réel : Kafka Connect lit l'API toutes les 5 minutes et Spark Streaming traite les messages par micro-lots de 10 à 15 secondes.\n" +
    "En bas, le chemin batch : les fichiers de trajets et la météo archivée, traités par Spark et lancés par Airflow.\n" +
    "Les deux chemins écrivent dans le même lakehouse Delta, en trois couches : Bronze garde le brut, Silver nettoie et contrôle, Gold prépare le cube et les prévisions.\n" +
    "Enfin, tout est publié dans PostgreSQL, que lisent Superset et Grafana.\n" +
    "Nous avons choisi Lambda car l'historique arrive en fichiers mensuels et le temps réel en flux : deux rythmes différents.");
}

function slide8() {
  const s = content("Réalisation", "09  ·  DÉMONSTRATION", "Le tableau de bord métier (Superset)");
  const im = shot(s, "superset_dashboard.png", 0.6, 1.6, 6.95, "a1_dash", { alt: "Dashboard Superset BikeFlow" });
  const sx = im.w / 1600, sy = im.h / 1170;
  const marks = [[1, 32 + 501 - 46, 89 + 10], [2, 32 + 1536 - 46, 345 + 10], [3, 808 + 760 - 46, 761 + 10], [4, 1067 + 501 - 46, 89 + 10]];
  marks.forEach(([n, cx, cy]) => numCircle(s, n, im.x + cx * sx - 0.03, im.y + cy * sy, 0.36, K.orange, `a2_m${n}`, 13));
  const items = [
    ["Situation en direct", "Nombre de stations vides et pleines au dernier relevé."],
    ["Où et quand ?", "Carte de chaleur : part du temps où les stations sont vides, par quartier et par heure."],
    ["Que faire ?", "Liste des stations qui risquent de se vider dans 30 min, avec leur nom."],
    ["Le modèle est-il fiable ?", "Erreur du modèle comparée à la méthode de référence (persistance)."],
  ];
  items.forEach(([t, d], i) => {
    const y = 1.7 + i * 1.25;
    numCircle(s, i + 1, 7.95, y + 0.02, 0.5, K.orange, `a${i + 3}_n`);
    text(s, t, 8.65, y - 0.02, 4.05, 0.42, { size: 18, bold: true, name: `a${i + 3}_t` });
    text(s, d, 8.65, y + 0.4, 4.05, 0.75, { size: 14, color: K.deep, name: `a${i + 3}_d` });
  });
  s.addNotes(
    "Voici le tableau de bord Superset, celui de l'opérateur. Les numéros correspondent aux zones de la capture.\n" +
    "Un : en haut à gauche, combien de stations sont vides ou pleines en ce moment.\n" +
    "Deux : la carte de chaleur montre, pour les 15 quartiers les plus touchés, à quelle heure les stations sont vides. Plus c'est foncé, plus c'est fréquent.\n" +
    "Trois : la liste des stations à risque dans 30 minutes ; c'est la liste de travail des équipes de redistribution.\n" +
    "Quatre : un graphique qui compare l'erreur du modèle à celle de la méthode de référence, pour savoir si on peut lui faire confiance.");
}

function slide9() {
  const s = content("Réalisation", "10  ·  TABLEAUX DE BORD", "Deux tableaux de bord, deux usages");
  const g = shot(s, "grafana_dashboard.png", 0.6, 1.6, 5.95, "a1_g", { frame: "1F2A30", alt: "Grafana : monitoring temps réel" });
  const tw = (g.h) * dims["superset_chart_6.png"] + 0.12;
  shot(s, "superset_chart_6.png", 12.73 - tw, 1.6, tw, "a2_s", { line: T.line, alt: "Superset : stations à risque" });
  const blocks = [
    [0.6, "LuActivity", "Grafana : surveiller le flux", ["Débit, latence et lignes rejetées à chaque micro-lot", "Rafraîchi toutes les 10 s, sur les 6 dernières heures", "Pour l'équipe data : une panne se voit tout de suite"], "a3"],
    [12.73 - tw, "LuMonitor", "Superset : décider où agir", ["Stations qui vont se vider ou se remplir, avec leur nom", "Prévision à +30 et +60 min pour chaque station", "Lecture seule sur la base de service (compte bi_reader)"], "a4"],
  ];
  blocks.forEach(([x, ic, t, bullets, a]) => {
    iconCircle(s, ic, x, g.bottom + 0.25, 0.55, K.green, a + "_i");
    text(s, t, x + 0.7, g.bottom + 0.25, 5.2, 0.55, { size: 18, bold: true, valign: "middle", name: a + "_t" });
    text(s, bullets.map((b, j) => ({ text: b, options: { bullet: { indent: 15 }, breakLine: j < bullets.length - 1 } })),
      x, g.bottom + 0.95, 5.95, 1.2, { size: 14, color: K.deep, psa: 4, name: a + "_b" });
  });
  s.addNotes(
    "Nous avons deux tableaux de bord, pour deux publics.\n" +
    "À gauche, Grafana : c'est l'écran de l'équipe technique. Il montre le débit, le retard des données et les lignes rejetées par les contrôles qualité. Il se rafraîchit toutes les 10 secondes. Le trou que l'on voit dans la courbe de latence correspond à un gel de notre machine : le monitoring l'a bien rendu visible.\n" +
    "À droite, Superset : c'est l'écran de l'opérateur. La table liste les stations qui vont se vider, avec leur nom et la prévision.\n" +
    "Superset ne peut que lire la base : il utilise un compte en lecture seule.");
}

function slide10() {
  const s = content("Réalisation", "07  ·  INGESTION ET TRAITEMENT", "Un pipeline automatisé et contrôlé");
  const a = shot(s, "airflow_graph.png", 0.6, 1.6, 12.13, "a1_af", { line: T.line, alt: "Graphe du DAG Airflow bikeflow_lambda" });
  text(s, "Le DAG Airflow bikeflow_lambda : les 12 tâches de l'exécution complète du 19/12/2026, toutes réussies (environ 1 h 10).",
    0.6, a.bottom + 0.1, 12.13, 0.32, { size: 12, color: T.muted, italic: true, name: "a1_cap" });
  const f = [
    ["LuRadio", "Ingestion sans code", "Kafka Connect lit l'API GBFS toutes les 5 min (2\u00A0connecteurs)."],
    ["LuFilter", "Contrôle qualité", "19 règles Great Expectations ; une ligne rejetée part en quarantaine avec sa règle."],
    ["LuRefreshCw", "Rejouable sans doublon", "Bronze garde tout ; Silver est mis à jour par MERGE, sans créer de doublon."],
    ["LuActivity", "Deux rythmes", "Temps réel : micro-lots de 10 à 15 s. Batch : DAG Airflow de 12 tâches."],
  ];
  f.forEach(([ic, t, d], i) => {
    const x = 0.6 + i * 3.093, y = 4.0;
    box(s, x, y, 2.85, 2.6, { fill: T.slateTint, name: `a${i + 2}_b` });
    iconCircle(s, ic, x + 0.28, y + 0.28, 0.7, K.green, `a${i + 2}_i`);
    text(s, t, x + 0.28, y + 1.1, 2.35, 0.42, { size: 17, bold: true, name: `a${i + 2}_t` });
    text(s, d, x + 0.28, y + 1.52, 2.35, 1.0, { size: 14, color: K.deep, name: `a${i + 2}_d` });
  });
  s.addNotes(
    "Tout le traitement batch est automatisé par un DAG Airflow de 12 tâches, que l'on voit ici lors de son exécution complète du 19 décembre : toutes les tâches sont vertes.\n" +
    "Quatre points nous ont paru importants.\n" +
    "L'ingestion : Kafka Connect lit l'API GBFS toutes les 5 minutes, sans code d'appel, avec deux connecteurs.\n" +
    "La qualité : 19 règles vérifient les données ; une ligne fausse n'est pas supprimée, elle est mise de côté avec la règle qu'elle viole.\n" +
    "La reprise : on peut rejouer les données sans créer de doublons.\n" +
    "Et deux rythmes : le temps réel traite les messages toutes les 10 à 15 secondes, le batch passe par le DAG Airflow.");
}

function slideML() {
  const s = content("Réalisation", "08  ·  MACHINE LEARNING", "Méthodologie du modèle de prévision");
  const steps = [
    ["LuDatabase", "Données", "Relevés Silver toutes les 5 min, météo et profil historique : 7 derniers jours."],
    ["LuSlidersHorizontal", "19 variables", "Stock actuel et passé, tendance, calendrier, météo, quartier."],
    ["LuSplit", "Découpage", "80 % les plus anciens pour apprendre, 20 % récents pour tester ; trou de 60 min."],
    ["LuBrainCircuit", "Un GBT par horizon", "Spark MLlib, à +30 et +60 min ; 40 itérations, profondeur 6."],
    ["LuFlaskConical", "Évaluer et suivre", "RMSE, MAE et R² contre la persistance ; essais et modèles dans MLflow."],
  ];
  steps.forEach(([ic, t, d], i) => {
    const x = 0.6 + i * 2.48, y = 1.7, w = 2.2;
    box(s, x, y, w, 2.5, { fill: T.slateTint, name: `a${i + 1}_b` });
    iconCircle(s, ic, x + 0.22, y + 0.24, 0.62, K.green, `a${i + 1}_i`);
    text(s, `${i + 1}`, x + w - 0.62, y + 0.2, 0.4, 0.5, { size: 22, bold: true, color: T.soft, font: HEAD, align: "right", name: `a${i + 1}_n` });
    text(s, t, x + 0.22, y + 1.0, w - 0.35, 0.42, { size: 16, bold: true, name: `a${i + 1}_t` });
    text(s, d, x + 0.22, y + 1.42, w - 0.35, 1.0, { size: 13, color: K.deep, name: `a${i + 1}_d` });
    if (i < steps.length - 1) arrow(s, x + w + 0.03, y + 1.25, 0.22, 0, `a${i + 2}_ar`);
  });
  box(s, 0.6, 4.45, 5.95, 1.9, { fill: K.deep, name: "a6_ref" });
  iconCircle(s, "LuCircleHelp", 0.85, 4.68, 0.55, K.green, "a6_refi");
  text(s, "La référence à battre : la persistance", 1.6, 4.68, 4.8, 0.55, { size: 18, bold: true, color: K.white, valign: "middle", name: "a6_reft" });
  text(s, "« Dans 30 minutes, la station aura autant de vélos que maintenant. » Un modèle n'est utile que s'il fait mieux que cette règle simple.",
    0.85, 5.35, 5.5, 0.9, { size: 14, color: T.soft, name: "a6_refd" });
  const stats = [["411 209", "lignes utiles (7 jours)"], ["318 836", "lignes d'entraînement"], ["82 584", "lignes de test"], ["2", "modèles enregistrés (+30 et +60 min)"]];
  stats.forEach(([n, l], i) => {
    const x = 6.85 + (i % 2) * 2.98, y = 4.45 + Math.floor(i / 2) * 0.98;
    box(s, x, y, 2.9, 0.9, { fill: T.greenTint, name: `a7_c${i}` });
    text(s, n, x + 0.15, y, 1.3, 0.9, { size: 20, bold: true, color: K.green, font: HEAD, valign: "middle", name: `a7_n${i}` });
    text(s, l, x + 1.42, y, 1.4, 0.9, { size: 11, color: K.ink, valign: "middle", name: `a7_l${i}` });
  });
  text(s, "Chiffres de l'entraînement lancé par Airflow le 20/12/2026 à 20:25 UTC (essai MLflow train-20261220-2025).", 0.6, 6.48, 12.1, 0.3,
    { size: 11, color: T.muted, name: "a8_src" });
  s.addNotes(
    "Voici comment nous construisons le modèle de prévision.\n" +
    "Un : on part des relevés Silver des 7 derniers jours, toutes les 5 minutes, enrichis de la météo et du profil historique de chaque station.\n" +
    "Deux : nous calculons 19 variables : le stock actuel et passé, sa tendance, l'heure et le jour, la météo et le quartier.\n" +
    "Trois : le découpage est temporel. On apprend sur les 80 % les plus anciens et on teste sur les 20 % les plus récents, avec un trou de 60 minutes pour qu'aucune information du futur ne fuie.\n" +
    "Quatre : un modèle GBT de Spark MLlib par horizon, 30 et 60 minutes.\n" +
    "Cinq : chaque modèle est comparé à la persistance, « dans 30 minutes ce sera comme maintenant », et tout est enregistré dans MLflow.\n" +
    "Le dernier entraînement a utilisé 318 836 lignes pour apprendre et 82 584 pour tester.");
}

function slideRGPD() {
  const s = content("Réalisation", "11  ·  RGPD ET GOUVERNANCE", "Des données protégées et documentées");
  const im = shot(s, "catalog_crop.png", 0.6, 1.6, 4.3, "a1_cat", { line: T.line, alt: "Catalogue de métadonnées BikeFlow" });
  text(s, "Le catalogue des 15 tables, généré par la tâche catalog : il échoue si une colonne personnelle apparaît en Silver ou en Gold.",
    0.6, im.bottom + 0.1, 4.3, 0.62, { size: 12, color: T.muted, italic: true, name: "a1_cap" });
  const m = [
    ["LuEyeOff", "Minimisation", "Ni nom ni e-mail en Silver ; âge en tranches."],
    ["LuKeyRound", "Pseudonymisation", "Clé SHA-256 salée ; le sel reste hors du code."],
    ["LuUserCheck", "Consentement", "Seuls les abonnés consentants entrent en Silver."],
    ["LuUsers", "Agrégats protégés", "Groupes de moins de 5 personnes supprimés."],
    ["LuTrash2", "Droit à l'effacement", "Bronze et Silver, purge VACUUM ; vérifié le 19/12."],
    ["LuClock", "Conservation limitée", "Bronze 30\u00A0j, quarantaine 14\u00A0j, Silver 365\u00A0j."],
  ];
  m.forEach(([ic, t, d], i) => {
    const x = 5.25 + (i % 2) * 3.8, y = 1.65 + Math.floor(i / 2) * 1.2;
    iconCircle(s, ic, x, y, 0.58, K.green, `a${i + 2}_i`);
    text(s, t, x + 0.75, y - 0.04, 2.95, 0.42, { size: 16, bold: true, name: `a${i + 2}_t` });
    text(s, d, x + 0.75, y + 0.38, 2.95, 0.7, { size: 13, color: K.deep, name: `a${i + 2}_d` });
  });
  box(s, 5.25, 5.3, 7.48, 0.9, { fill: K.deep, name: "a8_sec" });
  iconCircle(s, "LuLock", 5.45, 5.47, 0.56, K.green, "a8_seci");
  text(s, "Sécurité : un compte PostgreSQL pour écrire, un autre en lecture seule pour les tableaux de bord ; mots de passe dans un fichier .env non versionné.",
    6.2, 5.3, 6.4, 0.9, { size: 13, color: K.white, valign: "middle", name: "a8_sect" });
  text(s, "Exécution du 20/12/2026 sur des abonnés fictifs : 2 509 pseudonymisés ; 146 groupes publiés, 95 supprimés car ils comptaient moins de 5 personnes.",
    0.6, 6.42, 12.1, 0.32, { size: 11, color: T.muted, name: "a9_src" });
  s.addNotes(
    "Les flux de stations ne contiennent pas de donnée personnelle. Pour démontrer le RGPD, nous avons créé un fichier d'abonnés fictifs.\n" +
    "Six mesures : minimisation, ni nom ni e-mail après Bronze ; pseudonymisation par une clé SHA-256 salée, dont le sel est hors du code ; seuls les abonnés consentants passent en Silver ; les groupes de moins de 5 personnes sont supprimés des agrégats ; le droit à l'effacement, que nous avons vérifié ; et une durée de conservation par couche.\n" +
    "À gauche, le catalogue : chaque table y est décrite, et le traitement échoue si une colonne personnelle apparaît en Silver ou en Gold.\n" +
    "Enfin, la sécurité : des comptes séparés, et les mots de passe dans un fichier .env qui n'est pas versionné.");
}

function slide11() {
  pres.addSection({ title: "Bilan" });
  const s = content("Bilan", "12  ·  RÉSULTATS ET LIMITES", "Résultats, limites et améliorations");
  const chips = [["12 / 12", "tâches Airflow réussies"], ["24", "tests automatiques passés"], ["2 497", "stations avec une prévision"], ["8,87 M", "trajets réels traités"]];
  chips.forEach(([n, l], i) => {
    const x = 0.6 + i * 3.093;
    box(s, x, 1.62, 2.85, 0.78, { fill: T.greenTint, name: `a1_c${i}` });
    text(s, n, x + 0.2, 1.62, 1.15, 0.78, { size: 20, bold: true, color: K.green, font: HEAD, valign: "middle", name: `a1_n${i}` });
    text(s, l, x + 1.38, 1.62, 1.4, 0.78, { size: 12, color: K.ink, valign: "middle", name: `a1_l${i}` });
  });
  s.addChart(pres.charts.BAR, [
    { name: "Modèle", labels: ["+30 min", "+60 min"], values: [3.57, 4.18] },
    { name: "Persistance", labels: ["+30 min", "+60 min"], values: [2.92, 3.43] },
  ], {
    x: 0.6, y: 2.6, w: 5.9, h: 3.35, barDir: "col", barGrouping: "clustered", barGapWidthPct: 60,
    chartColors: ["0E9F6E", "64748B"], showLegend: true, legendPos: "t", legendFontSize: 12, legendFontFace: "+mn-lt", legendColor: "0B1F24",
    showTitle: true, title: "Erreur RMSE en vélos (plus bas = meilleur)", titleFontSize: 14, titleColor: "0B1F24", titleFontFace: "+mn-lt",
    showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: "0.00", dataLabelFontSize: 12, dataLabelColor: "0B1F24", dataLabelFontFace: "+mn-lt",
    catAxisLabelColor: "0B1F24", catAxisLabelFontSize: 13, catAxisLabelFontFace: "+mn-lt", catAxisLineShow: true,
    valAxisLabelColor: "64748B", valAxisLabelFontSize: 11, valAxisLabelFontFace: "+mn-lt", valAxisMinVal: 0, valAxisMaxVal: 5, valAxisMajorUnit: 1,
    valGridLine: { color: "E2E8F0", size: 0.75 }, catGridLine: { style: "none" }, objectName: "a2_chart",
  });
  text(s, "La persistance reste meilleure aux deux horizons : RMSE du modèle plus élevée d'environ 22 %, MAE aussi.", 0.6, 6.02, 5.9, 0.62,
    { size: 14, bold: true, color: K.ink, name: "a2_cap" });
  const lists = [
    [2.6, T.orangeTint, K.orange, "LuTriangleAlert", "Limites", ["Une seule machine (8,7 Go pour Docker) : lancement par phases", "Peu d'historique réel pour entraîner le modèle", "Kafka sans chiffrement ni authentification (poste local)"], "a3"],
    [4.68, T.greenTint, K.green, "LuRocket", "Améliorations", ["Ré-entraîner avec plusieurs semaines de relevés réels", "Utiliser les vrais quartiers de New York (fichier GeoJSON)", "Sécuriser Kafka (chiffrement TLS, authentification)"], "a4"],
  ];
  lists.forEach(([y, tint, col, ic, t, items, a]) => {
    box(s, 6.85, y, 5.88, 1.95, { fill: tint, name: a + "_b" });
    iconCircle(s, ic, 7.1, y + 0.22, 0.55, col, a + "_i");
    text(s, t, 7.8, y + 0.22, 4.5, 0.55, { size: 18, bold: true, font: HEAD, valign: "middle", name: a + "_t" });
    text(s, items.map((b, j) => ({ text: b, options: { bullet: { indent: 15 }, breakLine: j < items.length - 1 } })),
      7.1, y + 0.88, 5.45, 1.0, { size: 14, color: K.deep, psa: 3, name: a + "_l" });
  });
  s.addNotes(
    "Côté résultats : le DAG complet a réussi, les 24 tests automatiques passent, et 2 497 stations ont une prévision.\n" +
    "Pour juger le modèle, nous le comparons à la persistance, c'est-à-dire « dans une heure, ce sera comme maintenant ». Un modèle n'est utile que s'il fait mieux.\n" +
    "Au dernier entraînement, l'erreur RMSE de notre modèle est plus élevée d'environ 22 % que celle de la persistance, à 30 comme à 60 minutes, et la persistance reste aussi meilleure en erreur moyenne absolue (MAE). Un entraînement précédent, sur une autre période, faisait légèrement mieux qu'elle à 60 minutes : le résultat dépend de la période testée. Nous le disons clairement : le modèle n'est pas encore meilleur que la référence, car nous avons peu d'historique réel.\n" +
    "Les limites : tout tourne sur une seule machine, il faut donc lancer les services par phases ; l'historique réel est encore court ; et Kafka n'est pas chiffré, ce qui convient à un poste local mais pas à la production. En chemin, nous avons aussi corrigé le format des messages Kafka Connect et l'horodatage des relevés.\n" +
    "Pour la suite : plus d'historique réel, les vrais quartiers de New York et la sécurisation de Kafka.");
}

function slide12() {
  const s = pres.addSlide({ masterName: "BF_DARK", sectionTitle: "Bilan" });
  s.addText("Conclusion", { placeholder: "title" });
  const pts = [
    "Une chaîne Big Data complète, de l'API jusqu'aux tableaux de bord.",
    "Des données fiables : contrôlées, rejouables et protégées (RGPD).",
    "Un modèle en place et suivi, pas encore meilleur que la persistance : il lui faut plus d'historique réel.",
  ];
  pts.forEach((p, i) => {
    const y = 1.9 + i * 1.2;
    iconCircle(s, "LuCheck", 0.6, y, 0.6, K.green, `a${i + 1}_c`);
    text(s, p, 1.45, y - 0.1, 5.9, 0.8, { size: 18, color: K.white, valign: "middle", name: `a${i + 1}_t` });
  });
  box(s, 7.9, 1.6, 4.83, 4.1, { fill: K.deep, r: 0.14, name: "a4_p" });
  text(s, "Merci !", 8.3, 1.95, 4.1, 0.95, { size: 48, bold: true, color: K.white, font: HEAD, name: "a4_m" });
  text(s, "Merci à Mme Soukaina GOURAGUINE pour son encadrement et ses conseils tout au long du projet.", 8.3, 3.0, 4.1, 1.2,
    { size: 16, color: T.soft, name: "a4_r" });
  text(s, "Questions ?", 8.3, 4.5, 4.1, 0.7, { size: 28, bold: true, color: T.greenLight, font: HEAD, name: "a5_q" });
  logoCard(s, 0.6, 6.0, 2.6, "a5_logo");
  text(s, "Safaa HASSANI  ·  Ayoub LAFDAIGUI", 3.45, 6.0, 5, 0.68, { size: 14, color: T.mutedDark, valign: "middle", name: "a5_n" });
  s.addNotes(
    "Pour conclure : nous avons construit une chaîne Big Data complète, qui va de la lecture de l'API jusqu'aux tableaux de bord.\n" +
    "Les données sont contrôlées, rejouables et protégées.\n" +
    "Le modèle est en place et suivi dans MLflow ; il ne bat pas encore la persistance et doit être ré-entraîné avec plus d'historique réel.\n" +
    "Nous remercions Madame Gouraguine pour son encadrement. Merci de votre attention ; nous sommes prêts pour vos questions et pour la démonstration.");
}

(async () => {
  await prep();
  [slide1, slide2, slide3, slide4, slide5, slide6, slide7, slide10, slideML, slide8, slide9, slideRGPD, slide11, slide12].forEach((f) => f());
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("écrit :", OUT);
})();
