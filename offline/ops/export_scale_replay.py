"""Export a long official replay and fixed held-out recommendation queries."""
from datetime import datetime, timedelta, timezone
import json

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel


ROOT = 'hdfs://master:9000/user/hadoop/taobao-rec'
VERSION = 'official-2017-v1'
TARGET = f'{ROOT}/export/{VERSION}/online-scale-1202-1830-v1'
TZ = timezone(timedelta(hours=8))
BEGIN = datetime(2017, 12, 2, 18, 30, tzinfo=TZ)
END = BEGIN + timedelta(hours=2)
COLUMNS = ('event_ts', 'user_id', 'item_id', 'category_id', 'behavior')


def write_json(frame, name, sort=()):
    frame = frame.coalesce(1)
    if sort:
        frame = frame.sortWithinPartitions(*sort)
    frame.write.json(f'{TARGET}/{name}')


def prior_for(source, eligible, start):
    previous_day = (BEGIN - timedelta(days=1)).date()
    prior = source.where(F.col('event_date').between(previous_day, BEGIN.date())).where(
        F.col('event_ts').between(start - 86400, start - 1)
    ).join(F.broadcast(eligible), 'user_id', 'left_semi')
    return prior.groupBy('user_id', 'item_id', 'behavior').agg(F.max(F.struct(
        'event_ts', (-F.col('category_id')).alias('neg_category')
    )).alias('last')).select(F.col('last.event_ts').alias('event_ts'), 'user_id', 'item_id',
                            (-F.col('last.neg_category')).alias('category_id'), 'behavior')


def main():
    spark = SparkSession.builder.appName('taobao-scale-input-export').config(
        'spark.sql.session.timeZone', 'Asia/Shanghai'
    ).getOrCreate()
    source = spark.read.parquet(f'{ROOT}/data/{VERSION}/events')
    start, end = int(BEGIN.timestamp()), int(END.timestamp())
    events = source.where(F.col('event_date') == F.lit(BEGIN.date())).where(
        F.col('event_ts').between(start, end - 1)
    ).select(*COLUMNS).persist(StorageLevel.DISK_ONLY)
    try:
        n = events.count()
        if n < 600_000:
            raise ValueError(f'Only {n} events, short of a 60-second replay at 10,000/s')
        active = events.groupBy('user_id').agg(F.count('*').alias('n'), F.min('event_ts').alias('first'),
            F.max('event_ts').alias('last')).where((F.col('n') >= 20) & (F.col('first') < start + 2400)
                                                 & (F.col('last') >= end - 2400))
        order = Window.partitionBy(F.pmod('user_id', F.lit(2))).orderBy(F.xxhash64('user_id', F.lit('scale-v1')), 'user_id')
        observers = [row.user_id for row in active.withColumn('position', F.row_number().over(order))
                     .where(F.col('position') <= 5).select('user_id').orderBy('user_id').collect()]
        if len(observers) != 10:
            raise ValueError('Input must have ten pressure-test observer users')
        offline = spark.read.parquet(f'{ROOT}/experiments/{VERSION}/test/queries')
        labels = offline.where((F.col('date') == F.lit(BEGIN.date())) & (F.col('algorithm') == 'full') &
                               F.col('query_ts').between(start + 35 * 60, end)).select(
            'query_id', 'user_id', 'query_ts', 'window_seconds', 'labels')
        anchors = labels.select('query_id', 'user_id', 'query_ts').distinct()
        counts = {str(row.window_seconds): row['count'] for row in labels.where(F.size('labels') > 0)
                  .groupBy('window_seconds').count().collect()}
        record = {'data_version': VERSION, 'from_ts': start, 'until_ts': end, 'events': n,
                  'observed_users': observers, 'quality_queries': anchors.count(), 'positive_queries': counts,
                  'quality_user_count': anchors.select('user_id').distinct().count()}
        write_json(events, 'events', ('event_ts', 'user_id', 'item_id', 'behavior', 'category_id'))
        write_json(prior_for(source, spark.createDataFrame([(u,) for u in observers], 'user_id long'), start), 'preload')
        write_json(prior_for(source, anchors.select('user_id').distinct(), start), 'quality-preload')
        write_json(anchors, 'anchors', ('query_ts', 'user_id'))
        write_json(labels, 'labels', ('query_ts', 'user_id', 'window_seconds'))
        spark.sparkContext.parallelize([json.dumps(record, sort_keys=True)], 1).saveAsTextFile(TARGET + '/manifest')
        print(json.dumps(record, sort_keys=True), flush=True)
    finally:
        events.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
