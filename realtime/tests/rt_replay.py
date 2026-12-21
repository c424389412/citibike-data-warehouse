"""Bounded exact replay of a real ODS snapshot, no synthetic events."""
import json, sys, time
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
ODS='bike.rt.ods.station_status.v1'
DWD='bike.rt.dwd.station_status.v1'
BOOT='kafka:9092'

def consumer(group=None):
    return KafkaConsumer(bootstrap_servers=BOOT,group_id=group,enable_auto_commit=False,
                         isolation_level='read_committed',auto_offset_reset='none',request_timeout_ms=30000)

def partitions(c,topic):
    p=c.partitions_for_topic(topic)
    if not p: raise RuntimeError('No partitions for '+topic)
    return [TopicPartition(topic,i) for i in sorted(p)]

def ends(c,topic):
    return {str(tp.partition):n for tp,n in c.end_offsets(partitions(c,topic)).items()}

def scan(c,topic,start,end,limit_seconds=150):
    tps=partitions(c,topic); c.assign(tps)
    for tp in tps: c.seek(tp,start[str(tp.partition)])
    deadline=time.monotonic()+limit_seconds
    while any(c.position(tp)<end[str(tp.partition)] for tp in tps):
        if time.monotonic()>deadline: raise RuntimeError('Bounded scan timed out: '+topic)
        for tp,records in c.poll(timeout_ms=1000,max_records=1000).items():
            for r in records:
                if r.offset<end[str(tp.partition)]: yield r

mode=sys.argv[1]
if mode=='prepare':
    event_ms=int(sys.argv[2]); expected=int(sys.argv[3]); c=consumer()
    try:
        tps=partitions(c,ODS); end=ends(c,ODS); start={str(tp.partition):n for tp,n in c.beginning_offsets(tps).items()}
        found={}
        for r in scan(c,ODS,start,end):
            e=json.loads(r.value)
            if e['feed']=='station_status' and int(e['feed_updated_at'])*1000==event_ms:
                sid=e['station_id']; old=found.get(sid)
                if old and json.loads(old.value)['event_id']!=e['event_id']: raise RuntimeError('Ambiguous snapshot')
                found[sid]=r
        assert len(found)==expected,(len(found),expected)
        assert len({json.loads(r.value)['event_id'] for r in found.values()})==expected
        # Preserve original bytes and Kafka keys. Output JSONL on stdout for host evidence.
        import base64
        for sid,r in sorted(found.items()):
            print(json.dumps({'key':base64.b64encode(r.key).decode() if r.key is not None else None,'value':base64.b64encode(r.value).decode()}))
    finally: c.close()
elif mode=='offsets':
    c=consumer()
    try: print(json.dumps(ends(c,DWD)))
    finally: c.close()
elif mode=='replay':
    import base64
    rows=[json.loads(x) for x in sys.stdin if x.strip()]
    assert rows,'Empty replay'
    p=KafkaProducer(bootstrap_servers=BOOT,acks='all',retries=3,max_in_flight_requests_per_connection=1,request_timeout_ms=30000,max_block_ms=30000)
    target={}
    try:
        for row in rows:
            r=p.send(ODS,key=base64.b64decode(row['key']) if row['key'] is not None else None,value=base64.b64decode(row['value'])).get(timeout=45)
            k=str(r.partition); target[k]=max(target.get(k,0),r.offset+1)
        p.flush(timeout=45)
        print(json.dumps({'sent':len(rows),'target':target}))
    finally: p.close(timeout=10)
elif mode=='consumed':
    target=json.loads(sys.argv[2]); c=consumer('bike-rt-b-clean-v1')
    try:
        deadline=time.monotonic()+180
        while time.monotonic()<deadline:
            actual={k:c.committed(TopicPartition(ODS,int(k))) for k in target}
            if all(actual[k] is not None and actual[k]>=n for k,n in target.items()):
                print(json.dumps(actual)); break
            time.sleep(5)
        else: raise RuntimeError('Replay offsets not checkpoint-committed: '+str(actual))
    finally: c.close()
elif mode=='verify':
    start=json.loads(sys.argv[2]); c=consumer()
    try:
        end=ends(c,DWD); n=sum(1 for _ in scan(c,DWD,start,end)); print(json.dumps({'start':start,'end':end,'new_committed_dwd_records':n})); assert n==0,'Replay emitted DWD records'
    finally: c.close()
else: raise SystemExit('Unknown mode')
