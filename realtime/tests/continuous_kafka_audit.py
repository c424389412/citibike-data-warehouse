"""Bounded Kafka evidence for the live-input recovery test; no offset changes."""
import json
import sys
import time
from collections import Counter
from kafka import KafkaConsumer, TopicPartition

ODS = 'bike.rt.ods.station_status.v1'
DWD = 'bike.rt.dwd.station_status.v1'
DQ = 'bike.rt.dq.reject.v1'
META = 'bike.rt.ods.station_information.v1'
TOPICS = (ODS, DWD, DQ, META)

def consumer(group=None):
    return KafkaConsumer(bootstrap_servers='kafka:9092', group_id=group,
                         enable_auto_commit=False, isolation_level='read_committed',
                         auto_offset_reset='none', request_timeout_ms=30000)

def partitions(c, topic):
    p = c.partitions_for_topic(topic)
    if not p:
        raise RuntimeError('Missing Kafka topic: ' + topic)
    return [TopicPartition(topic, n) for n in sorted(p)]

def offsets(c, topic):
    return {str(tp.partition): n for tp, n in c.end_offsets(partitions(c, topic)).items()}

def scan(c, topic, start, end):
    tps = partitions(c, topic)
    c.assign(tps)
    low = c.beginning_offsets(tps)
    for tp in tps:
        k = str(tp.partition)
        if not low[tp] <= start[k] <= end[k]:
            raise RuntimeError('Kafka retention or offsets changed during test')
        c.seek(tp, start[k])
    deadline = time.monotonic() + 150
    while any(c.position(tp) < end[str(tp.partition)] for tp in tps):
        if time.monotonic() > deadline:
            raise RuntimeError('Bounded scan timed out: ' + topic)
        for tp, records in c.poll(timeout_ms=1000, max_records=1000).items():
            for record in records:
                if record.offset < end[str(tp.partition)]:
                    yield record

def wait_commits(group, topic, target):
    c = consumer(group)
    try:
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            actual = {p: c.committed(TopicPartition(topic, int(p))) for p in target}
            if all(actual[p] is not None and actual[p] >= n for p, n in target.items()):
                return actual
            time.sleep(3)
        raise RuntimeError('Offsets not committed: ' + str((topic, target, actual)))
    finally:
        c.close()

def main():
    mode = sys.argv[1]
    c = consumer()
    try:
        if mode == 'start':
            ends = {t: offsets(c, t) for t in TOPICS}
            # No historical ODS backlog may contaminate the test interval.
            for topic in (ODS, META):
                wait_commits('bike-rt-b-clean-v1', topic, ends[topic])
            print(json.dumps(ends))
            return
        if mode != 'audit':
            raise ValueError(mode)
        start = json.loads(sys.argv[2])
        baseline, first = map(int, sys.argv[3:5])
        ends = {t: offsets(c, t) for t in (ODS, META)}
        for topic in (ODS, META):
            wait_commits('bike-rt-b-clean-v1', topic, ends[topic])
        ends.update({t: offsets(c, t) for t in (DWD, DQ)})
        rows = {}
        for r in scan(c, ODS, start[ODS], ends[ODS]):
            e = json.loads(r.value)
            if int(e['feed_updated_at'])*1000 > baseline:
                rows[e['event_id']] = e
        if not rows:
            raise RuntimeError('No fresh real ODS events')
        dwd, target = [], {}
        for r in scan(c, DWD, start[DWD], ends[DWD]):
            e = json.loads(r.value)
            dwd.append(e)
            k = str(r.partition)
            target[k] = max(target.get(k, 0), r.offset+1)
        if not target:
            raise RuntimeError('No newly committed DWD records')
        wait_commits('bike-rt-b-agg-v1', DWD, target)
        accepted = [e for e in dwd if e['event_ms'] > baseline]
        counts = Counter(e['event_id'] for e in accepted)
        if any(n != 1 for n in counts.values()):
            raise RuntimeError('Duplicate DWD event IDs')
        keys = {(e['station_id'], e['event_ms']) for e in accepted}
        if len(keys) != len(accepted):
            raise RuntimeError('Duplicate DWD station/time keys')
        reject = {}
        for r in scan(c, DQ, start[DQ], ends[DQ]):
            e = json.loads(r.value)
            try:
                raw = json.loads(e['raw'])
                if raw.get('feed') == 'station_status' and raw.get('event_id') in rows:
                    reject[raw['event_id']] = e['reason']
            except (ValueError, TypeError, KeyError):
                continue
        missing = set(rows) - set(counts) - set(reject)
        unexpected = set(counts) - set(rows)
        if missing or unexpected:
            raise RuntimeError('Unaccounted ODS or DWD records: ' + str((len(missing), len(unexpected))))
        if not accepted or not any(e['event_ms'] > first for e in accepted):
            raise RuntimeError('No later fresh status accepted after fault injection')
        latest = {}
        for e in accepted:
            sid = str(e['station_id'])
            if sid not in latest or e['event_ms'] > latest[sid]['event_ms']:
                latest[sid] = {'event_ms': e['event_ms'], 'event_id': e['event_id']}
        print(json.dumps({'start':start, 'end':ends, 'unique_fresh_ods':len(rows),
                          'accepted':len(accepted), 'rejected_only':len(set(reject)-set(counts)),
                          'reject_reasons':dict(Counter(reject[k] for k in set(reject)-set(counts))),
                          'after_first_snapshot':sum(e['event_ms'] > first for e in accepted),
                          'latest':latest, 'duplicate_dwd':0}))
    finally:
        c.close()

if __name__ == '__main__':
    main()
