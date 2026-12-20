import json
from pathlib import Path

source = {'type':'postgres','uid':'olist-postgres'}
def target(sql, fmt='table'):
    return [{'refId':'A','datasource':source,'editorMode':'code','rawQuery':True,'rawSql':sql,'format':fmt}]
def panel(i, title, kind, sql, x, y, w, h, fmt='table', unit=None):
    result = {'id':i,'title':title,'type':kind,'datasource':source,'targets':target(sql,fmt),
              'gridPos':{'x':x,'y':y,'w':w,'h':h},'options':{},'fieldConfig':{'defaults':{},'overrides':[]}}
    if unit: result['fieldConfig']['defaults']['unit'] = unit
    return result
panels = [
    panel(1,'Événements Kafka reçus','stat','SELECT COALESCE(SUM(kafka_events),0) AS value FROM olist_stream_metrics',0,0,6,5),
    panel(2,'Commandes Silver','stat','SELECT COALESCE(SUM(silver_orders),0) AS value FROM olist_stream_metrics',6,0,6,5),
    panel(3,'Prédictions','stat','SELECT COALESCE(SUM(predictions),0) AS value FROM olist_stream_metrics',12,0,6,5),
    panel(4,'Rejets','stat','SELECT COALESCE(SUM(rejected),0) AS value FROM olist_stream_metrics',18,0,6,5),
    panel(5,'Événements et prédictions par minute','timeseries','SELECT time AS time, kafka_events AS "Kafka", predictions AS "Prédictions" FROM olist_stream_metrics WHERE $__timeFilter(time) ORDER BY time',0,5,12,9,'time_series'),
    panel(6,'Délai Kafka vers Bronze','timeseries','SELECT time AS time, mean_ingestion_seconds AS "Moyenne", max_ingestion_seconds AS "Maximum" FROM olist_stream_metrics WHERE $__timeFilter(time) ORDER BY time',12,5,12,9,'time_series','s'),
    panel(7,'Dernières collectes Spark','table','SELECT run_at, status, duration_seconds FROM olist_monitor_runs ORDER BY run_at DESC LIMIT 20',0,14,16,8),
    panel(8,'Collectes en erreur','stat',"SELECT COUNT(*) AS value FROM olist_monitor_runs WHERE status = 'error'",16,14,8,8),
]
panels.extend([
    panel(9, 'État des composants', 'table',
          "SELECT DISTINCT ON (service) service, CASE WHEN up THEN 'disponible' ELSE 'indisponible' END AS état, collected_at FROM olist_service_metrics ORDER BY service, collected_at DESC",
          0,22,12,8),
    panel(10, 'Retard Kafka en offsets', 'timeseries',
          'SELECT collected_at AS time, lag AS "Retard" FROM olist_kafka_lag WHERE $__timeFilter(collected_at) ORDER BY collected_at',
          12,22,12,8,'time_series'),
])
panels.append(panel(11, 'Durée des derniers micro-lots Spark', 'table',
    "SELECT DISTINCT ON (stage) stage, batch_id, input_rows, duration_ms, collected_at FROM olist_stream_runtime WHERE duration_ms IS NOT NULL ORDER BY stage, collected_at DESC", 0,30,24,8))
# Les volumes sont informatifs. Un rejet ou une erreur déclenche une alerte visuelle.
for p in panels:
    if p['id'] in (1, 2, 3):
        p['fieldConfig']['defaults']['color'] = {'mode':'fixed', 'fixedColor':'blue'}
    elif p['id'] in (4, 8):
        p['fieldConfig']['defaults']['color'] = {'mode':'thresholds'}
        p['fieldConfig']['defaults']['thresholds'] = {
            'mode':'absolute', 'steps':[{'color':'green','value':None}, {'color':'red','value':1}]
        }
dashboard = {'uid':'olist-monitoring','title':'Olist | Monitoring du flux','schemaVersion':39,'version':1,
             'timezone':'utc','refresh':'1m','time':{'from':'now-6h','to':'now'},'panels':panels,'tags':['olist','spark','kafka']}
Path(__file__).parent.joinpath('dashboards','olist-monitoring.json').write_text(json.dumps(dashboard,indent=2,ensure_ascii=False),encoding='utf-8')