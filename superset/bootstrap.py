"""Crée le dataset et le tableau de bord Olist via l'API Superset."""
import json
import os
import time
from urllib.parse import quote_plus
import requests

BASE = 'http://localhost:8088'
session = requests.Session()


def call(method, path, payload=None):
    response = session.request(method, BASE + path, json=payload, timeout=90)
    if not response.ok:
        raise RuntimeError(f'{method} {path} : HTTP {response.status_code} {response.text[:800]}')
    return response.json() if response.content else {}


def find(resource, key, value):
    result = call('GET', f'/api/v1/{resource}/?q=(page_size:100)')['result']
    return next((item['id'] for item in result if item.get(key) == value), None)


def main():
    for attempt in range(90):
        try:
            token = call('POST', '/api/v1/security/login', {'username':'admin', 'password':os.environ['SUPERSET_ADMIN_PASSWORD'], 'provider':'db', 'refresh':True})['access_token']
            break
        except (requests.RequestException, RuntimeError, KeyError):
            if attempt == 89: raise
            time.sleep(3)
    session.headers['Authorization'] = 'Bearer ' + token
    csrf = call('GET', '/api/v1/security/csrf_token/')['result']
    session.headers['X-CSRFToken'] = csrf
    session.headers['Referer'] = BASE
    uri = 'postgresql+psycopg2://olist:' + quote_plus(os.environ['OLIST_DB_PASSWORD']) + '@olist-postgres:5432/olist_analytics'
    db = find('database', 'database_name', 'Olist Analytics')
    if not db:
        db = call('POST', '/api/v1/database/', {'database_name':'Olist Analytics', 'sqlalchemy_uri':uri, 'expose_in_sqllab':True})['id']
    dataset = find('dataset', 'table_name', 'olist_risk_daily')
    if not dataset:
        dataset = call('POST', '/api/v1/dataset/', {'database':db, 'schema':'public', 'table_name':'olist_risk_daily'})['id']
    title = 'Olist | Risques d’annulation'
    dashboard = find('dashboard', 'dashboard_title', title)
    if not dashboard:
        dashboard = call('POST', '/api/v1/dashboard/', {'dashboard_title':title, 'slug':'olist-risques', 'published':True})['id']
    metric = {'expressionType':'SQL', 'sqlExpression':'SUM(order_count)', 'label':'Commandes', 'optionName':'metric_orders'}
    mean = {'expressionType':'SQL', 'sqlExpression':'SUM(mean_score * order_count) / NULLIF(SUM(order_count), 0)', 'label':'Score moyen', 'optionName':'metric_score'}
    charts = [
        ('Commandes analysées', 'big_number_total', {'metric':metric, 'subheader':'Prédictions du flux Olist'}),
        ('Répartition des risques', 'pie', {'groupby':['risk_level'], 'metric':metric, 'show_legend':True, 'show_labels':True}),
        ('Score moyen par risque', 'bar', {'groupby':['risk_level'], 'metrics':[mean], 'row_limit':100}),
    ]
    chart_ids = []
    for name, viz, options in charts:
        chart = find('chart', 'slice_name', name)
        if not chart:
            params = {'datasource':f'{dataset}__table', 'viz_type':viz, 'row_limit':100, **options}
            chart = call('POST', '/api/v1/chart/', {'slice_name':name, 'viz_type':viz, 'datasource_id':dataset, 'datasource_type':'table', 'params':json.dumps(params), 'dashboards':[dashboard]})['id']
        chart_ids.append((chart, name))
    position = {'DASHBOARD_VERSION_KEY':'v2', 'ROOT_ID':{'type':'ROOT','id':'ROOT_ID','children':['GRID_ID']},
                'GRID_ID':{'type':'GRID','id':'GRID_ID','children':['ROW-olist'],'parents':['ROOT_ID']},
                'ROW-olist':{'type':'ROW','id':'ROW-olist','children':[f'CHART-{i}' for i, _ in chart_ids], 'parents':['ROOT_ID','GRID_ID'], 'meta':{'background':'BACKGROUND_TRANSPARENT'}}}
    for i, name in chart_ids:
        position[f'CHART-{i}'] = {'type':'CHART','id':f'CHART-{i}','parents':['ROOT_ID','GRID_ID','ROW-olist'],'children':[], 'meta':{'chartId':i,'sliceName':name,'width':4,'height':40}}
    call('PUT', f'/api/v1/dashboard/{dashboard}', {'position_json':json.dumps(position), 'published':True})
    print(f'Dashboard disponible sur http://localhost:8088/superset/dashboard/olist-risques/ (id {dashboard})')


if __name__ == '__main__': main()