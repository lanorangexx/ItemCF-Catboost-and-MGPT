"""Join actual Flink snapshot publications to separate held-out purchase labels."""
import argparse
import csv
import json
import math
from pathlib import Path
import time

from taobao_rec.store import Store, config


def key(user, timestamp):
    return int(user), int(timestamp)


def metrics(top, labels):
    ranks = [r for r, item in enumerate(top, 1) if item in labels]
    ideal = sum(1 / math.log2(r + 1) for r in range(1, min(len(labels), 10) + 1))
    return int(bool(ranks)), len(ranks) / len(labels), sum(1 / math.log2(r + 1) for r in ranks) / ideal


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True)
    parser.add_argument('--labels', type=Path, required=True)
    parser.add_argument('--receipts', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--wait-seconds', type=float, default=0)
    args = parser.parse_args()
    with args.receipts.open(encoding='utf-8') as handle:
        receipt_rows = [row for row in csv.DictReader(handle) if row['kind'] == 'query']
    receipts = {key(row['user_id'], row['event_ts']): row for row in receipt_rows}
    with args.labels.open(encoding='utf-8') as handle:
        labels = [row for row in map(json.loads, handle)]
    expected = {key(row['user_id'], row['query_ts']) for row in labels}
    deadline = time.monotonic() + args.wait_seconds
    db = Store(config())
    try:
        while True:
            snapshots = db.query('''SELECT user_id,query_ts,partition_id,offset_num,sent_ms,committed_ms,payload
                FROM stream_eval_snapshot WHERE run_id=%s ORDER BY query_ts,user_id''', (args.run,))
            ready = {key(row['user_id'], row['query_ts']) for row in snapshots if row['committed_ms'] is not None}
            if expected <= ready or time.monotonic() >= deadline:
                break
            time.sleep(0.5)
    finally:
        db.close()
    published = {key(row['user_id'], row['query_ts']): row for row in snapshots}
    if set(receipts) != expected or len(receipt_rows) != len(expected) or set(published) - expected:
        raise ValueError('Unexpected or missing query markers in Kafka receipts or output')
    output = {}
    scored = []
    for label in labels:
        query = key(label['user_id'], label['query_ts'])
        receipt = receipts[query]
        row = published.get(query)
        payload = json.loads(row['payload']) if row else {}
        top = [int(r['item_id']) for r in payload.get('top', [])][:10]
        latency = None
        if row:
            if (row['partition_id'], row['offset_num']) != (int(receipt['partition']), int(receipt['offset'])):
                raise ValueError('Flink output offset differs from the exact query marker')
            if payload['logical_ts'] != query[1] or payload['fallback'] == 'ranker_unavailable':
                raise ValueError('Flink published an incorrect cutoff or used a ranker fallback')
            if len(top) != len(set(top)) or len(top) != 10:
                raise ValueError('Unexpected number of distinct ranked recommendations')
            if row['committed_ms'] is not None:
                latency = row['committed_ms'] - row['sent_ms']
                if latency < 0:
                    raise ValueError('Commit timestamp precedes send timestamp; check clocks')
        answers = set(label.get('labels') or [])
        hit, recall, ndcg = metrics(top, answers) if answers else (None, None, None)
        deadline_hit = int(bool(hit and latency is not None and latency <= 3000)) if answers else None
        scored.append({**label, 'actual_top10': top, 'published': row is not None,
                       'partition': int(receipt['partition']), 'offset': int(receipt['offset']),
                       'hot_window_end': payload.get('hot_window_end'), 'latency_ms': latency,
                       'hit': hit, 'recall': recall, 'ndcg': ndcg, 'hit_within_3s': deadline_hit})
    for period in sorted({row['window_seconds'] for row in labels}):
        group = [row for row in scored if row['window_seconds'] == period]
        eligible = [row for row in group if row['hit'] is not None]
        n = len(eligible)
        output[str(period)] = {
            'queries': len(group), 'published': sum(row['published'] for row in group),
            'positive_queries': n, 'hits': sum(row['hit'] for row in eligible),
            **{field: sum(row[field] for row in eligible) / n if n else None
               for field in ('hit', 'recall', 'ndcg', 'hit_within_3s')},
        }
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / 'actual-top10.jsonl').open('x', encoding='utf-8') as handle:
        for row in scored:
            print(json.dumps(row), file=handle)
    summary = {'run': args.run, 'source': 'Flink stream_eval_snapshot', 'by_window_seconds': output}
    (args.output / 'hit-summary.json').write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(summary), flush=True)


if __name__ == '__main__':
    main()
