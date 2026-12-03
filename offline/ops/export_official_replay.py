"""Export one reproducible historical interval and the initial observer state."""
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel


ROOT = 'hdfs://master:9000/user/hadoop/taobao-rec'
VERSION = 'official-2017-v1'
TARGET = f'{ROOT}/export/{VERSION}/online-replay-1202-0530'
TZ = timezone(timedelta(hours=8))
BEGIN = datetime(2017, 12, 2, 5, 30, tzinfo=TZ)
END = BEGIN + timedelta(minutes=45)
COLUMNS = ('event_ts', 'user_id', 'item_id', 'category_id', 'behavior')


def main():
    spark = SparkSession.builder.appName('taobao-official-replay-export').config(
        'spark.sql.session.timeZone', 'Asia/Shanghai'
    ).getOrCreate()
    source = spark.read.parquet(f'{ROOT}/data/{VERSION}/events')
    start, end = int(BEGIN.timestamp()), int(END.timestamp())
    events = source.where(F.col('event_date') == F.lit(BEGIN.date())).where(
        F.col('event_ts').between(start, end - 1)
    ).select(*COLUMNS).persist(StorageLevel.DISK_ONLY)
    try:
        summary = events.agg(F.count('*').alias('events'), F.countDistinct('user_id').alias('users'),
                             F.min('event_ts').alias('first'), F.max('event_ts').alias('last')).first()
        active = events.groupBy('user_id').agg(
            F.count('*').alias('actions'), F.min('event_ts').alias('first'), F.max('event_ts').alias('last')
        ).where((F.col('actions') >= 20) & (F.col('first') < start + 900) & (F.col('last') >= start + 1500))
        parity = F.pmod(F.col('user_id'), F.lit(2))
        observers = active.withColumn('parity', parity).withColumn('position', F.row_number().over(
            Window.partitionBy('parity').orderBy(F.xxhash64('user_id', F.lit('official-replay-1')), 'user_id')
        )).where(F.col('position') <= 5).orderBy('user_id').collect()
        if len(observers) != 10 or summary.events < 40000:
            raise ValueError(f'Replay interval needs ten active observers and at least 40000 events: {summary}')
        users = [row.user_id for row in observers]
        prior = source.where(F.col('event_date').between((BEGIN - timedelta(days=1)).date(), BEGIN.date())).where(
            F.col('event_ts').between(start - 86400, start - 1) & F.col('user_id').isin(users)
        ).groupBy('user_id', 'item_id', 'behavior').agg(F.max(F.struct(
            'event_ts', (-F.col('category_id')).alias('neg_category')
        )).alias('last')).select(F.col('last.event_ts').alias('event_ts'), 'user_id', 'item_id',
                                (-F.col('last.neg_category')).alias('category_id'), 'behavior')
        events.coalesce(1).sortWithinPartitions(*COLUMNS).write.json(TARGET + '/events')
        prior.coalesce(1).sortWithinPartitions(*COLUMNS).write.json(TARGET + '/preload')
        record = {
            'data_version': VERSION, 'from_ts': start, 'until_ts': end,
            'timezone': 'Asia/Shanghai', 'events': summary.events, 'distinct_users': summary.users,
            'first_event_ts': summary.first, 'last_event_ts': summary.last, 'preload_seconds': 86400,
            'observed_users': users, 'observed_actions': {str(row.user_id): row.actions for row in observers},
            'observer_rule': '5 per Kafka partition, stable hash, at least 20 events, active before minute 15 and after minute 25',
        }
        import json
        print(json.dumps(record, sort_keys=True), flush=True)
        spark.sparkContext.parallelize([json.dumps(record, sort_keys=True)], 1).saveAsTextFile(TARGET + '/manifest')
    finally:
        events.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
