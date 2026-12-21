import json,sys,math
rows=json.load(open(sys.argv[1],encoding='utf-8'))
cols=['station_id','representative_name','median_lat','median_lng','observed_days','total_departures','total_arrivals','total_flow','avg_departures_per_observed_day','flow_level','balance_type','peak_flow_pattern','analysis_start','analysis_end','batch_id']
def val(v):
    if v is None:return 'NULL'
    if isinstance(v,(int,float)):
        assert math.isfinite(v);return str(v)
    return "CONVERT(X'"+str(v).encode().hex()+"' USING utf8mb4)"
assert rows and len({r['station_id'] for r in rows})==len(rows)
print('CREATE TEMPORARY TABLE bike_dw.rt_history_stage LIKE bike_dw.rt_history_profile;')
for i in range(0,len(rows),100):
    values=[]
    for r in rows[i:i+100]:
        r['batch_id']='b202502'
        values.append('('+','.join(val(r[k]) for k in cols)+')')
    print('INSERT INTO bike_dw.rt_history_stage ('+','.join(cols)+') VALUES '+','.join(values)+';')
print('START TRANSACTION; DELETE FROM bike_dw.rt_history_profile; INSERT INTO bike_dw.rt_history_profile SELECT * FROM bike_dw.rt_history_stage; COMMIT;')
