"""Enregistre les requêtes Superset des graphiques du dashboard Olist."""
import json, os
import requests
from bootstrap import call, session, BASE


def main():
    token = call('POST', '/api/v1/security/login', {'username':'admin', 'password':os.environ['SUPERSET_ADMIN_PASSWORD'], 'provider':'db', 'refresh':True})['access_token']
    session.headers['Authorization'] = 'Bearer ' + token
    session.headers['X-CSRFToken'] = call('GET', '/api/v1/security/csrf_token/')['result']
    session.headers['Referer'] = BASE
    dataset = next(x['id'] for x in call('GET','/api/v1/dataset/?q=(page_size:100)')['result'] if x['table_name']=='olist_risk_daily')
    metric = {'expressionType':'SQL','sqlExpression':'SUM(order_count)','label':'Commandes','optionName':'metric_orders'}
    mean = {'expressionType':'SQL','sqlExpression':'SUM(mean_score * order_count) / NULLIF(SUM(order_count), 0)','label':'Score moyen','optionName':'metric_score'}
    charts = call('GET','/api/v1/chart/?q=(page_size:100)')['result']
    for chart in charts:
        name = chart['slice_name']
        if name not in ('Commandes analysées','Répartition des risques','Score moyen par risque'): continue
        viz = 'big_number_total' if name == 'Commandes analysées' else 'pie' if name == 'Répartition des risques' else 'table'
        metric_used = mean if name == 'Score moyen par risque' else metric
        columns = [] if viz == 'big_number_total' else ['risk_level']
        form = {'datasource':f'{dataset}__table','viz_type':viz,'metric':metric_used,'metrics':[metric_used],
                'groupby':columns,'query_mode':'aggregate','row_limit':100,'show_legend':True,'show_labels':True}
        query = {'datasource':{'id':dataset,'type':'table'}, 'force':False, 'result_format':'json','result_type':'full',
                 'form_data':form,'queries':[{'columns':columns,'metrics':[metric_used], 'filters':[],
                 'extras':{'having':'','where':''},'row_limit':100,'order_desc':True,'annotation_layers':[],
                 'url_params':{},'custom_params':{},'custom_form_data':{}}]}
        call('PUT',f"/api/v1/chart/{chart['id']}",{'viz_type':viz,'params':json.dumps(form),'query_context':json.dumps(query)})
        response = session.get(BASE + f"/api/v1/chart/{chart['id']}/data/",timeout=90)
        print(name, 'HTTP', response.status_code, 'résultat', bool(response.json().get('result')))
        if not response.ok: raise RuntimeError(response.text[:700])

if __name__ == '__main__': main()