from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    table = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    table.get_config().set('parallelism.default', '2')
    for feed in ('station_information', 'station_status'):
        table.execute_sql(f"""CREATE TEMPORARY TABLE {feed} (
            schema_version INT, feed STRING, station_id STRING,
            feed_updated_at BIGINT, collected_at_ms BIGINT,
            event_id STRING, payload_json STRING
        ) WITH (
            'connector'='kafka', 'topic'='bike.rt.ods.{feed}.v1',
            'properties.bootstrap.servers'='kafka:9092',
            'properties.group.id'='bike-rt-smoke-{feed}',
            'scan.startup.mode'='earliest-offset', 'scan.bounded.mode'='latest-offset',
            'format'='json', 'json.fail-on-missing-field'='true'
        )""")
        result = table.execute_sql(f'''SELECT COUNT(*), COUNT(DISTINCT station_id),
            SUM(CASE WHEN station_id IS NULL OR event_id IS NULL OR payload_json IS NULL THEN 1 ELSE 0 END)
            FROM {feed}''')
        with result.collect() as rows:
            count, stations, invalid = next(rows)
        if count <= 0 or stations <= 0 or invalid != 0:
            raise RuntimeError(f'{feed}: count={count}, stations={stations}, invalid={invalid}')
        print(f'[SUCCESS] FLINK {feed}: records={count}, stations={stations}, invalid={invalid}', flush=True)


if __name__ == '__main__':
    main()
