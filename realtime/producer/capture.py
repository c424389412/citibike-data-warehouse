"""GBFS 1.1 capture. Preserve source records; use feed timestamp separately from station report time."""
import argparse
import hashlib
import json
import time
import urllib.request
from datetime import datetime, timezone

DISCOVERY = 'https://gbfs.citibikenyc.com/gbfs/gbfs.json'
TOPICS = {'station_information': 'bike.rt.ods.station_information.v1',
          'station_status': 'bike.rt.ods.station_status.v1'}


def get_json(url):
    for attempt in range(4):
        try:
            request = urllib.request.Request(url, headers={'User-Agent': 'bike-dw-learning/1.0'})
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)


def envelopes(feed, payload):
    now = int(time.time() * 1000)
    updated = int(payload['last_updated'])
    stations = payload['data']['stations']
    if not isinstance(stations, list) or not stations:
        raise ValueError(f'{feed}: empty or invalid stations')
    result = []
    for record in stations:
        sid = str(record['station_id']).strip()
        if not sid:
            raise ValueError('empty station ID')
        raw = json.dumps(record, sort_keys=True, ensure_ascii=False, separators=(',', ':'))
        event_id = hashlib.sha256(f'{feed}\n{updated}\n{sid}\n{raw}'.encode()).hexdigest()
        result.append(dict(schema_version=1, feed=feed, station_id=sid,
                           feed_updated_at=updated, collected_at_ms=now,
                           source_last_reported=record.get('last_reported'),
                           event_id=event_id, payload_json=raw))
    return result


def main():
    from kafka import KafkaProducer
    parser = argparse.ArgumentParser()
    parser.add_argument('--rounds', type=int, default=1)
    parser.add_argument('--interval', type=int, default=60)
    args = parser.parse_args()
    if args.rounds < 1 or args.interval < 60:
        parser.error('rounds must be positive; interval must be at least 60s')
    feeds = {item['name']: item['url'] for item in get_json(DISCOVERY)['data']['en']['feeds']}
    producer = KafkaProducer(bootstrap_servers='kafka:9092', acks='all', retries=5,
                             max_in_flight_requests_per_connection=1,
                             compression_type='gzip', linger_ms=20,
                             key_serializer=lambda x: x.encode(),
                             value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode())
    try:
        for i in range(args.rounds):
            # Station metadata is slower-moving; refresh once per finite invocation.
            for feed in (TOPICS if i == 0 else ['station_status']):
                payload = get_json(feeds[feed])
                rows = envelopes(feed, payload)
                futures = [producer.send(TOPICS[feed], key=r['station_id'], value=r) for r in rows]
                for future in futures:
                    future.get(timeout=60)
                producer.flush(timeout=60)
                print(f'[SUCCESS] {feed} records={len(rows)} feed_updated_at={payload["last_updated"]} collected={datetime.now(timezone.utc).isoformat()}')
            if i + 1 < args.rounds:
                time.sleep(max(args.interval, int(payload.get('ttl') or 0)))
    finally:
        producer.close(timeout=30)


if __name__ == '__main__':
    main()
