"""Streaming SQL sinks: latest station state, quality/region windows and DWD archive."""
import json
from pathlib import Path
from pyflink.table import TableEnvironment,EnvironmentSettings

ROOT='hdfs://hadoop01:9000/bike-dw/realtime'
FIELDS='event_id STRING, station_id STRING, event_ms BIGINT, collected_ms BIGINT, report_age_s BIGINT, bikes INT, docks INT, installed BOOLEAN, renting BOOLEAN, returning BOOLEAN, active BOOLEAN, stale BOOLEAN, ratio DOUBLE, risk STRING, delta_bikes INT, metadata_known BOOLEAN, name STRING, region_id STRING, capacity INT, latitude DOUBLE, longitude DOUBLE'
LATEST='station_id STRING, event_id STRING, event_ms BIGINT, bikes INT, docks INT, risk STRING, ratio DOUBLE, delta_bikes INT, report_age_s BIGINT, active BOOLEAN, stale BOOLEAN, metadata_known BOOLEAN, name STRING, region_id STRING, capacity INT, latitude DOUBLE, longitude DOUBLE'
WINDOW='window_start TIMESTAMP(3), window_end TIMESTAMP(3), region_id STRING, samples BIGINT, stations BIGINT, avg_bikes DOUBLE, avg_docks DOUBLE, empty_samples BIGINT, full_samples BIGINT, stale_samples BIGINT, unknown_dimension_samples BIGINT, net_inventory_change BIGINT, change_samples BIGINT'

def q(s): return "'"+str(s).replace("'","''")+"'"
def opts(d): return ','.join(q(k)+'='+q(v) for k,v in d.items())

def main():
    secret=json.loads(Path('/app/rt-secrets/mysql.json').read_text())
    t=TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg=t.get_config(); cfg.set('pipeline.name','bike-rt-b-aggregate-v1'); cfg.set('parallelism.default','1'); cfg.set('table.local-time-zone','UTC')
    cfg.set('execution.checkpointing.interval','30s'); cfg.set('execution.checkpointing.mode','EXACTLY_ONCE'); cfg.set('execution.checkpointing.dir',ROOT+'/checkpoints/aggregate'); cfg.set('state.checkpoints.dir',ROOT+'/checkpoints/aggregate'); cfg.set('table.exec.state.ttl','24 h'); cfg.set('table.exec.source.idle-timeout','180 s')
    source={'connector':'kafka','topic':'bike.rt.dwd.station_status.v1','properties.bootstrap.servers':'kafka:9092','properties.group.id':'bike-rt-b-agg-v1','properties.isolation.level':'read_committed','scan.startup.mode':'earliest-offset','format':'json','json.fail-on-missing-field':'true'}
    t.execute_sql(f'CREATE TEMPORARY TABLE dwd ({FIELDS}, event_time AS TO_TIMESTAMP_LTZ(event_ms,3), WATERMARK FOR event_time AS event_time - INTERVAL \'2\' MINUTE) WITH ({opts(source)})')
    def jdbc(alias,fields,key):
        config={'connector':'jdbc','url':'jdbc:mysql://172.19.0.1:3306/bike_dw?sslMode=REQUIRED&connectionTimeZone=UTC','table-name':alias,'username':secret['username'],'password':secret['password'],'driver':'com.mysql.cj.jdbc.Driver','sink.buffer-flush.max-rows':'100','sink.buffer-flush.interval':'2s','sink.max-retries':'3'}
        t.execute_sql(f'CREATE TEMPORARY TABLE {alias} ({fields}, PRIMARY KEY ({key}) NOT ENFORCED) WITH ({opts(config)})')
    jdbc('rt_station_latest',LATEST,'station_id')
    for minutes in (5,15): jdbc(f'rt_region_{minutes}m',WINDOW,'window_start,region_id')
    t.execute_sql(f"CREATE TEMPORARY TABLE archive ({FIELDS}) WITH ('connector'='filesystem','path'='{ROOT}/dwd','format'='json','sink.rolling-policy.file-size'='16MB','sink.rolling-policy.rollover-interval'='1 min','sink.rolling-policy.check-interval'='15 s')")
    ss=t.create_statement_set()
    names=', '.join(c.strip().split()[0] for c in LATEST.split(','))
    ss.add_insert_sql(f'INSERT INTO rt_station_latest SELECT {names} FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY event_time DESC) AS rn FROM dwd) WHERE rn=1')
    ss.add_insert_sql('INSERT INTO archive SELECT '+', '.join(c.strip().split()[0] for c in FIELDS.split(','))+' FROM dwd')
    for m in (5,15):
        ss.add_insert_sql(f'''INSERT INTO rt_region_{m}m SELECT window_start,window_end,region_id,COUNT(*),COUNT(DISTINCT station_id),AVG(CAST(bikes AS DOUBLE)),AVG(CAST(docks AS DOUBLE)),SUM(CAST(CASE WHEN risk='EMPTY' THEN 1 ELSE 0 END AS BIGINT)),SUM(CAST(CASE WHEN risk='FULL' THEN 1 ELSE 0 END AS BIGINT)),SUM(CAST(CASE WHEN stale THEN 1 ELSE 0 END AS BIGINT)),SUM(CAST(CASE WHEN NOT metadata_known THEN 1 ELSE 0 END AS BIGINT)),SUM(CAST(delta_bikes AS BIGINT)),COUNT(delta_bikes) FROM TABLE(TUMBLE(TABLE dwd,DESCRIPTOR(event_time),INTERVAL '{m}' MINUTE)) GROUP BY window_start,window_end,region_id''')
    result=ss.execute()
    client=result.get_job_client()
    if client is not None: print("[SUBMITTED]",client.get_job_id(),flush=True)

if __name__=='__main__': main()
