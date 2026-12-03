"""Collect formal Kafka/Flink/MySQL replay measurements and render figures."""
import argparse
import csv
from collections import defaultdict
import json
from pathlib import Path
import signal
import time
from urllib.parse import urlencode
from urllib.error import URLError

from confluent_kafka import Consumer, KafkaException, TopicPartition

from taobao_rec.engine_metrics import rest
from taobao_rec.replay import topic_for, topic_partition_count
from taobao_rec.store import Store, config, now_ms


def kafka_client(settings, group):
    return Consumer({'bootstrap.servers': settings['kafka'], 'group.id': group, 'enable.auto.commit': False})


def partitions(settings, run):
    return [TopicPartition(topic_for(run), partition) for partition in range(topic_partition_count(settings, run))]


def broker_end(client, topics):
    return [client.get_watermark_offsets(topic, timeout=2, cached=False)[1] for topic in topics]


def source_metrics(settings, job_id, vertices):
    totals = defaultdict(int)
    for vertex in vertices:
        if 'source' not in vertex['name'].lower():
            continue
        prefix = f"/jobs/{job_id}/vertices/{vertex['id']}/subtasks/metrics"
        names = [row['id'] for row in rest(settings, prefix)
                 if row['id'].endswith(('pendingRecords', 'KafkaConsumer.records-consumed-total'))]
        if names:
            for row in rest(settings, prefix + '?' + urlencode({'get': ','.join(names), 'agg': 'sum'})):
                if 'sum' in row:
                    key = 'pending_records' if row['id'].endswith('pendingRecords') else 'kafka_consumer_records'
                    totals[key] += int(float(row['sum']))
    return dict(totals)


def telemetry(args):
    settings = config()
    client = kafka_client(settings, f'metrics-{args.run}')
    topics = partitions(settings, args.run)
    db = Store(settings)
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    fields = ['time_ms', 'state', 'kafka_end', 'kafka_consumer_records', 'pending_records', 'rec_commits']
    try:
        with Path(args.output).open('x', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            while running:
                started = time.monotonic()
                row = {'time_ms': now_ms()}
                try:
                    row['kafka_end'] = sum(broker_end(client, topics))
                    row['rec_commits'] = db.query('SELECT COUNT(*) AS n FROM rec_commits WHERE run_id=%s', (args.run,))[0]['n']
                    job = rest(settings, f'/jobs/{args.job}')
                    row['state'] = job['state']
                    if row['state'] == 'RUNNING':
                        row.update(source_metrics(settings, args.job, job['vertices']))
                except Exception as exc:
                    row.setdefault('state', 'unavailable')
                    print(f'Telemetry gap: {type(exc).__name__}: {exc}', flush=True)
                writer.writerow(row)
                handle.flush()
                time.sleep(max(0, 1 - (time.monotonic() - started)))
    finally:
        db.close()
        client.close()


def verify(args):
    settings = config()
    client = kafka_client(settings, f'flink-{args.run}')
    topics = partitions(settings, args.run)
    deadline = time.monotonic() + args.wait
    end = consumed = None
    next_status = 0
    try:
        while time.monotonic() < deadline:
            try:
                if time.monotonic() >= next_status:
                    state = rest(settings, f'/jobs/{args.job}')['state']
                    if state in ('FAILED', 'CANCELED', 'SUSPENDED'):
                        raise RuntimeError(f'Flink job {args.job} ended in {state} before offset verification')
                    next_status = time.monotonic() + 15
                end = broker_end(client, topics)
                consumed = [topic.offset for topic in client.committed(topics, timeout=3)]
                if end == consumed:
                    checkpoint = rest(settings, f'/jobs/{args.job}/checkpoints')['latest']['completed']
                    if checkpoint:
                        print(json.dumps({'kafka_end_by_partition': end, 'checkpoint_offset_by_partition': consumed,
                                          'checkpoint_id': checkpoint['id'], 'checkpoint_path': checkpoint.get('external_path')}))
                        return
            except (KafkaException, TimeoutError, URLError):
                pass
            time.sleep(2)
        raise RuntimeError(f'Kafka checkpoint offsets did not catch up: end={end} committed={consumed}')
    finally:
        client.close()


def hot_latency(args):
    partition_count = topic_partition_count(config(), args.run)
    with Path(args.receipts).open(encoding='utf-8') as source:
        markers = defaultdict(dict)
        for row in csv.DictReader(source):
            if row['kind'] == 'progress':
                markers[int(row['event_ts'])][int(row['partition'])] = int(row['sent_ms'])
    db = Store(config())
    try:
        windows = db.query('SELECT window_end, committed_ms FROM item_hot_snapshot WHERE run_id=%s ORDER BY window_end', (args.run,))
    finally:
        db.close()
    with Path(args.output).open('x', newline='', encoding='utf-8') as handle:
        writer = csv.writer(handle)
        writer.writerow(['window_end', 'marker_sent_ms', 'committed_ms', 'latency_ms'])
        for row in windows:
            sends = markers[row['window_end']]
            if set(sends) != set(range(partition_count)):
                raise ValueError(f"Missing progress marker for a partition: {row['window_end']}")
            sent = max(sends.values())
            latency = row['committed_ms'] - sent
            if latency < 0:
                raise ValueError('Negative hot window latency')
            writer.writerow([row['window_end'], sent, row['committed_ms'], latency])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    jobs = parser.add_subparsers(dest='job_type', required=True)
    telemetry_args = jobs.add_parser('telemetry')
    verify_args = jobs.add_parser('verify')
    verify_args.add_argument('--wait', type=int, default=110)
    hot = jobs.add_parser('hot-latency')
    for job in (telemetry_args, verify_args, hot):
        job.add_argument('--run', required=True)
    for job in (telemetry_args, verify_args):
        job.add_argument('--job', required=True)
    for job in (telemetry_args, hot):
        job.add_argument('--output', required=True)
    hot.add_argument('--receipts', required=True)
    args = parser.parse_args()
    {'telemetry': telemetry, 'verify': verify, 'hot-latency': hot_latency}[args.job_type](args)


if __name__ == '__main__':
    main()
