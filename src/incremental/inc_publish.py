"""Append-only batch publication with immutable candidates and a persistent HDFS plan.
Run serially, with no concurrent writers or readers requiring snapshot isolation.
"""

# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import json
import re
import subprocess
import uuid
from pathlib import Path

from pyspark.sql import functions as F
from common.spark_common import create_spark
from dwd.publish_dwd import (DATASETS, WAREHOUSE, discover_partitions,
                         get_expected_metrics, validate_data, describe_properties)

SQL = Path(__file__).resolve().parents[2] / 'sql'
ROOT = WAREHOUSE + '/_incremental'
TABLES = {'trip': 'dwd_trip_detail', 'event': 'dwd_station_event',
          'dws': 'dws_station_flow_1h', 'daily': 'ads_station_demand_daily'}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def equal(left, right, label):
    right = right.select(*left.columns)
    require(not left.exceptAll(right).limit(1).count() and
            not right.exceptAll(left).limit(1).count(), label + ': content mismatch')
    print('[CHECK] exact content:', label, flush=True)


def schema_signature(df):
    return {f.name: f.dataType.simpleString() for f in df.schema}


class Store:
    def __init__(self, spark):
        self.spark = spark
        sc = spark.sparkContext
        self.Path = sc._jvm.org.apache.hadoop.fs.Path
        self.fs = self.Path(ROOT).getFileSystem(sc._jsc.hadoopConfiguration())

    def exists(self, path):
        return self.fs.exists(self.Path(path))

    def mkdir(self, path):
        require(self.fs.mkdirs(self.Path(path)), 'Cannot mkdir ' + path)

    def write(self, path, value):
        # Publish journal atomically via rename; do not overwrite any existing plan.
        temp = path + '.' + uuid.uuid4().hex + '.tmp'
        out = self.fs.create(self.Path(temp), False)
        try:
            out.writeBytes(json.dumps(value, ensure_ascii=True, sort_keys=True))
        finally:
            out.close()
        require(not self.exists(path) and self.fs.rename(self.Path(temp), self.Path(path)),
                'Cannot publish journal ' + path)

    def read(self, path):
        return json.loads(subprocess.check_output(['hdfs', 'dfs', '-cat', path], text=True))

    def locations(self, table, col):
        return {r[0].split('=', 1)[1] for r in self.spark.sql('SHOW PARTITIONS ' + table).collect()
                if r[0].startswith(col + '=')}

    def location(self, table, col, value):
        props = describe_properties(self.spark,
            f"DESCRIBE EXTENDED {table} PARTITION ({col}='{value}')",
            section='# Detailed Partition Information')
        loc = props.get('Location', '').rstrip('/')
        require(bool(loc) and loc.startswith('hdfs://'), 'Invalid partition location ' + str(props))
        return loc

    def current(self, table, col, value, registered):
        return self.location(table, col, value) if value in registered else None

    def data(self, table, root):
        return self.spark.read.schema(self.spark.table(table).schema).parquet(root).select(*self.spark.table(table).columns)


def read_stage(spark, store, kind, month):
    root = f'{WAREHOUSE}/_staging/{TABLES[kind]}_{month}'
    conf = 'spark.sql.sources.partitionColumnTypeInference.enabled'
    spark.conf.set(conf, 'true' if kind == 'event' else 'false')
    values = discover_partitions(store.fs, store.Path, root, DATASETS[kind], month)
    frame = spark.read.parquet(root)
    expected = get_expected_metrics(spark, kind, month)
    validate_data(frame, kind, month, expected, 'Incremental staging ' + kind)
    return frame, values


def compute(spark, store, kind, month, affected):
    table = 'bike_dw.' + TABLES[kind]
    old = spark.table(table)
    if kind in ('trip', 'event'):
        incoming, values = read_stage(spark, store, kind, month)
        require(schema_signature(incoming) == schema_signature(old), 'Staging schema differs from table')
        require(not old.where(F.col('source_month') == month).limit(1).count(),
                'Month already present without this batch journal; inspect before retry')
        if kind == 'trip':
            require(not old.where(F.col('source_month') > month).limit(1).count(), 'Only append new months in chronological order')
            require(not old.select('ride_id').join(incoming.select('ride_id'), 'ride_id', 'inner').limit(1).count(),
                    'Duplicate ride IDs across months; stop and investigate')
            return incoming.select(*old.columns), values
        affected = values
        # Cross-month dates are merged from all previous source months, not overwritten.
        merged = old.where(F.col('event_date').isin(affected)).unionByName(incoming)
        check = merged.selectExpr('COUNT(*) AS n',
            'COUNT(DISTINCT source_month, ride_id, event_type) AS k').first()
        require(check.n == check.k, 'Duplicate event key in merged partition')
        return merged.select(*old.columns), affected
    require(bool(affected), 'Missing affected date list')
    if kind == 'dws':
        source = spark.table('bike_dw.dwd_station_event').where(F.col('event_date').isin(affected))
        source.createOrReplaceTempView('dwd_station_event')
    else:
        source = spark.table('bike_dw.dws_station_flow_1h').where(F.col('event_date').isin(affected))
        source.createOrReplaceTempView('dws_station_flow_1h')
    df = spark.sql((SQL / ('dws' if kind == 'dws' else 'ads') / (TABLES[kind] + '.sql')).read_text(encoding='utf-8'))
    require(schema_signature(df) == schema_signature(old), 'Aggregate schema differs from table')
    return df.select(*old.columns), affected


def verify_month(spark, kind, month):
    if kind in ('trip', 'event'):
        df = spark.table('bike_dw.' + TABLES[kind]).where(F.col('source_month') == month)
        validate_data(df, kind, month, get_expected_metrics(spark, kind, month), 'Published month ' + kind)


def verify_full(spark, month):
    trip = spark.table('bike_dw.dwd_trip_detail')
    ods = spark.table('bike_dw.ods_trip_raw')
    def month_counts(df):
        return {r.source_month: r['count'] for r in df.groupBy('source_month').count().collect()}
    require(month_counts(trip) == month_counts(ods), 'ODS/DWD month counts differ')
    require(trip.count() == trip.select('ride_id').distinct().count(), 'Global duplicate ride ID')
    event = spark.table('bike_dw.dwd_station_event')
    audit = spark.table('bike_dw.dq_trip_audit_monthly')
    expected = {(r.source_month, r.event_type.upper()): r.valid_after for r in audit.collect()}
    actual = {(r.source_month, r.event_type): r['count'] for r in event.groupBy('source_month','event_type').count().collect()}
    require(actual == expected, 'Event/audit totals differ: ' + str(actual))
    require(event.count() == event.select('source_month','ride_id','event_type').distinct().count(), 'Global duplicate event key')
    for m in sorted(month_counts(trip)):
        for kind in ('trip','event'):
            verify_month(spark, kind, m)
    event.createOrReplaceTempView('dwd_station_event')
    full_dws = spark.sql((SQL / 'dws' / 'dws_station_flow_1h.sql').read_text(encoding='utf-8'))
    equal(full_dws, spark.table('bike_dw.dws_station_flow_1h'), 'full DWS versus incremental')
    full_dws.createOrReplaceTempView('dws_station_flow_1h')
    full_daily = spark.sql((SQL / 'ads' / 'ads_station_demand_daily.sql').read_text(encoding='utf-8'))
    equal(full_daily, spark.table('bike_dw.ads_station_demand_daily'), 'full ADS daily versus incremental')
    print('[SUCCESS] Full reconciliation:', month_counts(trip), actual, flush=True)


def run(spark, store, kind, month, attempt, rollback=False):
    base = f'{ROOT}/{month}/{attempt}'
    store.mkdir(base)
    plan_path, done_path = f'{base}/{kind}.json', f'{base}/{kind}.done'
    abort_path = f'{base}/{kind}.rollback'
    table = 'bike_dw.' + TABLES[kind]
    col = 'source_month' if kind == 'trip' else 'event_date'
    require(spark.catalog.tableExists(table), 'Existing baseline table required: ' + table)
    require([c.name for c in spark.catalog.listColumns(table) if c.isPartition] == [col], 'Wrong target partition schema')
    if store.exists(abort_path):
        require(rollback, 'Batch stage has been rolled back; use a new recovery procedure')
        print('[SKIP] Already rolled back:', kind)
        return
    if rollback:
        require(not spark.table('bike_dw.dwd_trip_detail').where(F.col('source_month') > month).limit(1).count(), 'Only the latest published month may be rolled back')
        require(store.exists(plan_path), 'No plan to roll back')
        if kind == 'trip':
            require(not spark.table('bike_dw.dwd_station_event').where(F.col('source_month') == month).limit(1).count(), 'Roll back event publication first')
        order = ['trip','event','dws','daily']
        # Later stages must already be rolled back or never started.
        for later in order[order.index(kind)+1:]:
            require(not store.exists(f'{base}/{later}.json') or store.exists(f'{base}/{later}.rollback'),
                    'Roll back later partition stages first: ' + later)
    if not store.exists(plan_path):
        affected = []
        if kind != 'trip':
            prev = {'event':'trip','dws':'event','daily':'dws'}[kind]
            require(store.exists(f'{base}/{prev}.done') and not store.exists(f'{base}/{prev}.rollback'), 'Previous stage not committed')
            if kind in ('dws','daily'):
                affected = store.read(f'{base}/event.json')['values']
        df, values = compute(spark, store, kind, month, affected)
        root = f'{base}/data/{kind}_{uuid.uuid4().hex}'
        df.repartition(4, col).write.format('parquet').mode('errorifexists').partitionBy(col).save(root)
        require(store.exists(root + '/_SUCCESS'), 'Candidate has no success marker')
        candidate = store.data(table, root)
        equal(df, candidate, 'candidate ' + kind)
        actual_values = sorted(str(r[0]) for r in candidate.select(col).distinct().collect())
        require(actual_values == sorted(values), 'Unexpected candidate partitions')
        registered = store.locations(table, col)
        changes = []
        for value in values:
            old = store.current(table, col, value, registered)
            new = f'{root}/{col}={value}'
            require(store.exists(new), 'Missing candidate partition ' + new)
            changes.append({'value':value, 'old':old, 'new':new})
        plan = {'month':month, 'kind':kind, 'table':table, 'column':col,
                'root':root, 'values':values, 'changes':changes, 'rows':candidate.count()}
        store.write(plan_path, plan)
        print('[JOURNAL]', plan_path, flush=True)
    else:
        plan = store.read(plan_path)
    require(plan['month'] == month and plan['kind'] == kind and plan['table'] == table, 'Wrong journal')
    registered = store.locations(table, col)
    # Inspect every current partition before changing any metadata.
    current = {c['value']: store.current(table,col,c['value'],registered) for c in plan['changes']}
    for c in plan['changes']:
        require(current[c['value']] in (c['old'],c['new']), 'Unexpected location; refusing to overwrite: ' + str(c))
        if rollback and c['old']:
            require(store.exists(c['old']), 'Missing old partition: ' + c['old'])
        if not rollback:
            require(store.exists(c['new']), 'Missing new partition: ' + c['new'])
    for c in plan['changes']:
        value = c['value']
        wanted = c['old'] if rollback else c['new']
        if current[value] == wanted:
            continue
        spec = f"PARTITION ({col}='{value}')"
        if wanted is None:
            # Managed tables may delete the newly registered candidate on DROP.
            # Original inputs and all previous partition locations remain intact.
            spark.sql(f'ALTER TABLE {table} DROP IF EXISTS {spec}')
        elif current[value] is None:
            spark.sql(f"ALTER TABLE {table} ADD {spec} LOCATION '{wanted}'")
        else:
            spark.sql(f"ALTER TABLE {table} {spec} SET LOCATION '{wanted}'")
    spark.catalog.refreshTable(table)
    registered = store.locations(table,col)
    for c in plan['changes']:
        require(store.current(table,col,c['value'],registered) == (c['old'] if rollback else c['new']), 'Location reconciliation failed')
    if rollback:
        store.write(abort_path, {'month':month,'kind':kind})
        print('[SUCCESS] Rolled back partition metadata:', kind)
        return
    candidate = store.data(table, plan['root'])
    published = spark.table(table).where(F.col(col).isin(plan['values']))
    require(candidate.count() == plan['rows'], 'Candidate row count changed')
    equal(candidate, published, 'published ' + kind)
    verify_month(spark, kind, month)
    if not store.exists(done_path):
        store.write(done_path, {'month':month,'kind':kind,'rows':plan['rows']})
    print('[SUCCESS] Incremental stage:', kind, month, 'rows:', plan['rows'], flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('stage', choices=[*TABLES, 'verify'])
    p.add_argument('--month', required=True)
    p.add_argument('--attempt', default='a1')
    p.add_argument('--rollback', action='store_true')
    a = p.parse_args()
    if not re.fullmatch(r'\d{4}(0[1-9]|1[0-2])', a.month):
        p.error('Invalid month')
    if not re.fullmatch(r'a[1-9]\d*', a.attempt):
        p.error('Invalid attempt (use a1, a2, ...)')
    if a.rollback and a.stage == 'verify':
        p.error('Cannot roll back verify')
    spark = create_spark('citibike-inc-' + a.stage)
    try:
        if a.stage == 'dws' and not a.rollback:
            spark.conf.set('spark.sql.shuffle.partitions', '12')
            print('[OPT] DWS shuffle partitions=12', flush=True)
        if a.stage == 'verify':
            verify_full(spark, a.month)
        else:
            run(spark, Store(spark), a.stage, a.month, a.attempt, a.rollback)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
