"""Répare le dashboard BikeFlow dans Superset 4.0 via l'API REST (paramètres, query context, mise en page)."""
import json, os, urllib.request, http.cookiejar
B = "http://localhost:8088"
jar = http.cookiejar.CookieJar(); op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
H = {"Content-Type": "application/json", "Referer": B}
def call(path, data=None, method=None):
    r = urllib.request.Request(B + path, data=None if data is None else json.dumps(data).encode(), headers=H, method=method)
    try: return json.loads(op.open(r).read().decode() or "{}")
    except urllib.error.HTTPError as e: raise SystemExit(f"{method or 'GET'} {path} -> {e.code} {e.read().decode()[:400]}")
H["Authorization"] = "Bearer " + call("/api/v1/security/login", {"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"], "provider": "db", "refresh": True})["access_token"]
H["X-CSRFToken"] = call("/api/v1/security/csrf_token/")["result"]

DS = {d["table_name"]: d["id"] for d in call("/api/v1/dataset/?q=(page_size:100)")["result"]}

# Dataset virtuel : les 15 quartiers au plus fort taux de rupture. Superset refuse les sous-requêtes dans le filtre
# d'un graphique, pas dans la requête d'un dataset ; 112 quartiers ne tiennent pas, lisibles, sur une carte de chaleur.
TOP15_SQL = ("SELECT k.* FROM kpi_neighborhood_hour k JOIN (SELECT neighborhood FROM kpi_neighborhood_hour "
             "GROUP BY neighborhood ORDER BY AVG(rupture_rate) DESC LIMIT 15) t USING (neighborhood)")
# Dataset virtuel : stations à risque, avec leur nom (dim_station) et des colonnes en français pour la table du dashboard.
RISK_SQL = ('SELECT COALESCE(d.name, p.station_id) AS "Station", p.neighborhood AS "Quartier", p.capacity AS "Capacité", '
            'p.bikes_now AS "Vélos maintenant", ROUND(p.pred_bikes_30::numeric, 0) AS "Prévu à +30 min", '
            'ROUND(p.pred_bikes_60::numeric, 0) AS "Prévu à +60 min", '
            "CASE WHEN p.risk_empty_30 THEN 'Va se vider' ELSE 'Va se remplir' END AS \"Risque à +30 min\" "
            "FROM predictions_latest p LEFT JOIN dim_station d USING (station_id) WHERE p.risk_empty_30 OR p.risk_full_30")
DB_ID = next(d["id"] for d in call("/api/v1/database/?q=(page_size:100)")["result"] if d["database_name"] == "BikeFlow Serving")
for name, sql in (("kpi_rupture_top15", TOP15_SQL), ("stations_a_risque", RISK_SQL)):
    if name not in DS:
        DS[name] = call("/api/v1/dataset/", {"database": DB_ID, "schema": "public", "table_name": name, "sql": sql}, "POST")["id"]
        print(f"dataset virtuel {name} créé")
    else:
        call(f"/api/v1/dataset/{DS[name]}", {"sql": sql}, "PUT")
    call(f"/api/v1/dataset/{DS[name]}/refresh", {}, "PUT")
COLORS = "supersetColors"   # palette catégorielle par défaut de Superset : bleu clair / bleu nuit, bien contrastés
def M(expr): return {"expressionType": "SQL", "sqlExpression": expr, "label": expr, "hasCustomLabel": False}
def ctx(ds, fd, columns, metrics, orderby=None, filters=None, post=None, row_limit=10000, extra_where=""):
    fd = {**fd, "datasource": f"{ds}__table"}
    q = {"filters": filters or [], "extras": {"having": "", "where": extra_where}, "applied_time_extras": {},
         "columns": columns, "metrics": metrics, "orderby": orderby or [], "annotation_layers": [], "row_limit": row_limit,
         "series_columns": [], "series_limit": 0, "order_desc": True, "url_params": {}, "custom_params": {},
         "custom_form_data": {}, "post_processing": post or []}
    return fd, {"datasource": {"id": ds, "type": "table"}, "force": False, "queries": [q], "form_data": fd,
                "result_format": "json", "result_type": "full"}
def pivot(index, labels):
    return [{"operation": "pivot", "options": {"index": [index], "columns": [], "drop_missing_columns": False,
             "aggregates": {l: {"operator": "mean"} for l in labels}}}, {"operation": "flatten"}]

charts = {}
# 6 : carte de chaleur des ruptures : les 15 quartiers les plus touches x heure du jour (112 quartiers ne se lisent pas)
ds = DS["kpi_rupture_top15"]; m = {**M("AVG(rupture_rate)"), "label": "Taux de rupture", "hasCustomLabel": True}
# Superset 4.0 n'a pas "echarts_heatmap" (arrive en 4.1) : type historique "heatmap", servi par /superset/explore_json/,
# donc sans query context (query_context = None ci-dessous).
charts[6] = ("Ruptures : les 15 quartiers les plus touchés, par heure", "heatmap", ds,
    {"datasource": f"{ds}__table", "viz_type": "heatmap", "all_columns_x": "hour_of_day", "all_columns_y": "neighborhood",
     "metric": m, "linear_color_scheme": "oranges", "xscale_interval": 1, "yscale_interval": 1,
     "canvas_image_rendering": "pixelated", "normalize_across": "heatmap", "left_margin": 190, "bottom_margin": "auto",
     "y_axis_bounds": [0, 1], "y_axis_format": ".0%", "sort_x_axis": "alpha_asc", "sort_y_axis": "value_desc",
     "show_legend": True, "show_perc": False, "show_values": False, "row_limit": 10000, "time_range": "No filter",
     "adhoc_filters": []},
    None)
# 10 : courbe vélos moyens et température par heure (dernière semaine, réseau entier)
ds = DS["station_hour_cube"]
m1 = {**M("AVG(avg_bikes)"), "label": "Vélos disponibles (moyenne par station)", "hasCustomLabel": True}
m2 = {**M("AVG(temp_c)"), "label": "Température (°C)", "hasCustomLabel": True}
tr = [{"clause": "WHERE", "subject": "hour_ts", "operator": "TEMPORAL_RANGE", "comparator": "Last week", "expressionType": "SIMPLE"}]
axis = {"timeGrain": "PT1H", "columnType": "BASE_AXIS", "sqlExpression": "hour_ts", "label": "hour_ts", "expressionType": "SQL"}
charts[10] = ("Vélos et météo par heure", "echarts_timeseries_line", ds, *ctx(ds,
    {"viz_type": "echarts_timeseries_line", "x_axis": "hour_ts", "time_grain_sqla": "PT1H", "metrics": [m1, m2], "groupby": [],
     "adhoc_filters": tr, "row_limit": 10000, "show_legend": True, "legendType": "plain", "legendOrientation": "top",
     "rich_tooltip": True, "x_axis_time_format": "%d/%m", "y_axis_format": ",.0f", "truncate_metric": True,
     "order_desc": True, "color_scheme": COLORS},
    [axis], [m1, m2], [[m1, False]], [{"col": "hour_ts", "op": "TEMPORAL_RANGE", "val": "Last week"}], pivot("hour_ts", [m1["label"], m2["label"]])))
# 13 : erreur du modèle vs persistance par horizon
ds = DS["prediction_quality"]
m1 = {**M("AVG(mae)"), "label": "Modèle", "hasCustomLabel": True}
m2 = {**M("AVG(mae_persistence)"), "label": "Persistance", "hasCustomLabel": True}
# Axe X en texte ("30 min", "60 min") : un horizon numérique serait traité comme un axe continu (barres décalées).
xa = {"columnType": "BASE_AXIS", "sqlExpression": "CAST(horizon_min AS TEXT) || ' min'", "label": "Horizon", "expressionType": "SQL"}
# prediction_quality contient une ligne par (horizon, quartier, heure) PLUS une ligne globale par horizon
# (neighborhood = 'TOUS', hour_of_day = -1). Sans filtre, AVG(mae) ferait la moyenne non pondérée de toutes ces lignes ;
# la ligne TOUS donne l'erreur sur l'ensemble des prévisions évaluées, celle du rapport.
tous = "neighborhood = 'TOUS'"
f_tous = [{"clause": "WHERE", "expressionType": "SQL", "sqlExpression": tous, "subject": None, "operator": None, "comparator": None}]
charts[13] = ("Erreur moyenne : modèle contre persistance", "echarts_timeseries_bar", ds, *ctx(ds,
    {"viz_type": "echarts_timeseries_bar", "x_axis": {k: v for k, v in xa.items() if k != "columnType"}, "metrics": [m1, m2],
     "groupby": [], "adhoc_filters": f_tous, "orientation": "vertical", "x_axis_sort_asc": True, "show_legend": True,
     "legendType": "plain", "legendOrientation": "top", "y_axis_format": ",.2f", "row_limit": 10000, "rich_tooltip": True,
     "show_value": True, "y_axis_title": "Erreur moyenne (vélos)", "y_axis_title_margin": 40,
     "x_axis_title": "", "truncateYAxis": False, "color_scheme": COLORS},
    [xa], [m1, m2], [[m1, False]], None, pivot("Horizon", [m1["label"], m2["label"]]), extra_where=f"({tous})"))
# 11 / 12 : compteurs (même définition que Grafana)
ds = DS["live_station_state"]
for cid, name, where, sub in ((11, "Stations vides actuellement", "bikes = 0", "stations sans aucun vélo (dernier relevé)"),
                              (12, "Stations pleines actuellement", "docks = 0", "stations sans borne libre (dernier relevé)")):
    f = [{"clause": "WHERE", "expressionType": "SQL", "sqlExpression": where, "subject": None, "operator": None, "comparator": None}]
    charts[cid] = (name, "big_number_total", ds, *ctx(ds, {"viz_type": "big_number_total", "metric": "count", "adhoc_filters": f,
        "subheader": sub, "header_font_size": 0.4, "subheader_font_size": 0.125, "y_axis_format": "SMART_NUMBER"},
        [], ["count"], extra_where=f"({where})"))
# 8 : table des stations à risque (nom lisible, colonnes en français), celles qui vont se vider en tête
ds = DS["stations_a_risque"]
cols = ["Station", "Quartier", "Capacité", "Vélos maintenant", "Prévu à +30 min", "Prévu à +60 min", "Risque à +30 min"]
charts[8] = ("Stations à risque dans 30 minutes", "table", ds, *ctx(ds,
    {"viz_type": "table", "query_mode": "raw", "all_columns": cols, "order_by_cols": [json.dumps(["Prévu à +30 min", True])],
     "row_limit": 500, "server_page_length": 20, "adhoc_filters": [], "include_search": True, "show_cell_bars": False,
     "align_pn": False, "color_pn": False},
    cols, [], [["Prévu à +30 min", True]], row_limit=500))

existing = {c["id"] for c in call("/api/v1/chart/?q=(page_size:100)")["result"]}
ids = {}
for cid, (name, viz, ds, fd, qc) in charts.items():
    body = {"slice_name": name, "viz_type": viz, "datasource_id": ds, "datasource_type": "table",
            "params": json.dumps(fd), "query_context": None if qc is None else json.dumps(qc), "dashboards": [1]}
    if cid in existing: call(f"/api/v1/chart/{cid}", body, "PUT"); ids[cid] = cid
    else: ids[cid] = call("/api/v1/chart/", body, "POST")["id"]
    print(f"graphique {name!r} -> id {ids[cid]} ({'mis à jour' if cid in existing else 'créé'})")

# Mise en page propre : 3 compteurs, carte de chaleur, courbe + table, puis les graphiques ajoutés à la main.
uuid = {c["id"]: c.get("uuid") for c in call("/api/v1/chart/?q=(columns:!(id,uuid,slice_name),page_size:100)")["result"]}
names = {c["id"]: c["slice_name"] for c in call("/api/v1/chart/?q=(columns:!(id,slice_name),page_size:100)")["result"]}
dash = call("/api/v1/dashboard/1")["result"]
extra = [c for c in call("/api/v1/dashboard/1/charts")["result"] if c["id"] not in ids.values()]
rows = [[(ids[11], 4), (ids[12], 4), (ids[13], 4)], [(ids[6], 12)], [(ids[10], 6), (ids[8], 6)]]
if extra: rows.append([(c["id"], 4) for c in extra])
pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
       "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": dash["dashboard_title"]}},
       "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
for i, row in enumerate(rows, 1):
    rid = f"ROW-{i}"; pos["GRID_ID"]["children"].append(rid)
    pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for cid, w in row:
        k = f"CHART-{cid}"; pos[rid]["children"].append(k)
        pos[k] = {"type": "CHART", "id": k, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                  "meta": {"chartId": cid, "width": w, "height": 50 if i > 1 else 30, "sliceName": names.get(cid), "uuid": uuid.get(cid)}}
meta = json.loads(dash.get("json_metadata") or "{}"); meta["positions"] = pos; meta["color_scheme"] = COLORS
# Couleurs fixées par série (sinon le dashboard les attribue au hasard des graphiques) : modèle en vert, persistance
# (la référence) en gris ardoise, température en orange. Paires vérifiées pour les daltoniens.
meta["label_colors"] = {"Modèle": "#0E9F6E", "Persistance": "#64748B",
                        "Vélos disponibles (moyenne par station)": "#0E9F6E", "Température (°C)": "#F97316"}
meta.pop("shared_label_colors", None)
call("/api/v1/dashboard/1", {"position_json": json.dumps(pos), "json_metadata": json.dumps(meta)}, "PUT")
print("mise en page :", [[names.get(c) for c, _ in r] for r in rows])

# Vérification : on exécute le query context enregistré de chaque graphique, comme le ferait un rapport.
for cid in ids.values():
    raw = call(f"/api/v1/chart/{cid}")["result"]["query_context"]
    if not raw:   # graphique historique (heatmap) : rendu par /superset/explore_json/, pas par /api/v1/chart/data
        print(f"  {names.get(cid)!r:42} type historique, non vérifié ici"); continue
    qc = json.loads(raw); qc["force"] = True
    res = call("/api/v1/chart/data", qc, "POST")["result"][0]
    print(f"  {names.get(cid)!r:42} lignes={res.get('rowcount')} erreur={res.get('error')} colonnes={res.get('colnames')[:4]}")
