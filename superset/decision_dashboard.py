"""Crée un tableau de bord Superset dédié aux indicateurs Gold v1."""
import json
import os
import time

from bootstrap import BASE, call, find, session


def metric(expression, label):
    return {"expressionType": "SQL", "sqlExpression": expression,
            "label": label, "optionName": "metric_" + str(abs(hash(expression)))}


def main():
    for attempt in range(60):
        try:
            token = call("POST", "/api/v1/security/login", {
                "username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db", "refresh": True})["access_token"]
            break
        except Exception:
            if attempt == 59:
                raise
            time.sleep(3)
    session.headers["Authorization"] = "Bearer " + token
    session.headers["X-CSRFToken"] = call("GET", "/api/v1/security/csrf_token/")["result"]
    session.headers["Referer"] = BASE
    db = find("database", "database_name", "Olist Analytics")
    if not db:
        raise RuntimeError("Initialiser la connexion Olist Analytics avec bootstrap.py")
    datasets = {}
    for dimension in ("global", "categorie", "paiement", "risque_test", "statut"):
        name = f"olist_decision_{dimension}_v1"
        ds = find("dataset", "table_name", name)
        if not ds:
            ds = call("POST", "/api/v1/dataset/", {
                "database": db, "schema": "public", "table_name": name})["id"]
        datasets[dimension] = ds

    title = "Olist | Analyse décisionnelle v1"
    dashboard = find("dashboard", "dashboard_title", title)
    if not dashboard:
        dashboard = call("POST", "/api/v1/dashboard/", {
            "dashboard_title": title, "slug": "olist-decision-v1", "published": True})["id"]

    specs = [
        ("Total commandes", "global", "big_number_total", "SUM(order_count)", []),
        ("Annulations", "global", "big_number_total", "SUM(cancelled_count)", []),
        ("Taux d'annulation", "global", "big_number_total", "SUM(cancelled_count) * 1.0 / NULLIF(SUM(order_count), 0)", []),
        ("Commandes livrées", "global", "big_number_total", "SUM(non_cancelled_count)", []),
        ("Risque élevé (test)", "risque_test", "big_number_total",
         "SUM(CASE WHEN segment = 'élevé' THEN order_count ELSE 0 END)", []),
        ("Annulations par date", "global", "bar", "SUM(cancelled_count)", ["period_date"]),
        ("Annulations par catégorie", "categorie", "bar", "SUM(cancelled_count)", ["segment"]),
        ("Annulations par paiement", "paiement", "bar", "SUM(cancelled_count)", ["segment"]),
        ("Répartition des risques test", "risque_test", "pie", "SUM(order_count)", ["segment"]),
        ("Montants annulés par date", "global", "bar", "SUM(cancelled_amount)", ["period_date"]),
        ("Commandes par statut", "statut", "pie", "SUM(order_count)", ["order_status"]),
    ]
    charts = []
    for name, dimension, viz, expression, columns in specs:
        ds = datasets[dimension]
        m = metric(expression, name)
        params = {"datasource": f"{ds}__table", "viz_type": viz, "metric": m,
                  "metrics": [m], "groupby": columns, "row_limit": 1000, "granularity_sqla": "period_date",
                  "show_legend": True, "show_labels": True}
        query = {"datasource": {"id": ds, "type": "table"}, "force": False,
                 "result_format": "json", "result_type": "full", "form_data": params,
                 "queries": [{"columns": columns, "metrics": [m], "filters": [],
                              "extras": {"having": "", "where": ""}, "row_limit": 1000,
                              "order_desc": True, "annotation_layers": [], "url_params": {},
                              "custom_params": {}, "custom_form_data": {}}]}
        chart = find("chart", "slice_name", "Décision v1 | " + name)
        payload = {"viz_type": viz, "params": json.dumps(params),
                   "query_context": json.dumps(query)}
        if not chart:
            chart = call("POST", "/api/v1/chart/", {
                **payload, "slice_name": "Décision v1 | " + name, "datasource_id": ds,
                "datasource_type": "table", "dashboards": [dashboard]})["id"]
        else:
            call("PUT", f"/api/v1/chart/{chart}", payload)
        response = session.get(BASE + f"/api/v1/chart/{chart}/data/", timeout=120)
        if not response.ok or not response.json().get("result"):
            raise RuntimeError(f"Graphique {name} : HTTP {response.status_code} {response.text[:300]}")
        charts.append((chart, name, dimension))
        print("Graphique vérifié :", name)

    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for row, offset in enumerate(range(0, len(charts), 3)):
        row_id = f"ROW-decision-{row}"
        position["GRID_ID"]["children"].append(row_id)
        children = []
        position[row_id] = {"type": "ROW", "id": row_id, "children": children,
                            "parents": ["ROOT_ID", "GRID_ID"], "meta": {}}
        for chart, name, _ in charts[offset:offset+3]:
            cid = f"CHART-{chart}"
            children.append(cid)
            position[cid] = {"type": "CHART", "id": cid, "children": [],
                             "parents": ["ROOT_ID", "GRID_ID", row_id],
                             "meta": {"chartId": chart, "sliceName": name, "width": 4, "height": 40}}

    filters = [{"id": "NATIVE_FILTER-date", "name": "Date", "filterType": "filter_time",
                "type": "NATIVE_FILTER", "targets": [{"datasetId": datasets["global"], "column": {"name": "period_date"}}], "cascadeParentIds": [],
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "chartsInScope": [c[0] for c in charts]}]
    all_ids = [c[0] for c in charts]
    for dimension, label, column in [
        ("categorie", "Catégorie", "segment"), ("paiement", "Paiement", "segment"),
        ("risque_test", "Risque", "segment"), ("statut", "Statut", "order_status")]:
        scope_ids = [c[0] for c in charts if c[2] == dimension]
        filters.append({"id": "NATIVE_FILTER-" + dimension, "name": label,
                        "filterType": "filter_select", "type": "NATIVE_FILTER",
                        "targets": [{"datasetId": datasets[dimension], "column": {"name": column}}],
                        "controlValues": {"multiSelect": True, "enableEmptyFilter": False},
                        "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                        "chartsInScope": scope_ids})
    metadata = {"native_filter_configuration": filters,
                "cross_filters_enabled": False}
    call("PUT", f"/api/v1/dashboard/{dashboard}", {
        "position_json": json.dumps(position), "json_metadata": json.dumps(metadata), "published": True})
    print("Dashboard disponible : http://localhost:8088/superset/dashboard/olist-decision-v1/")


if __name__ == "__main__":
    main()
