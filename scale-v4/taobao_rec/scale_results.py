"""Summarize the measured Flink replay rates, latency, backlog, and coverage."""
import csv
import json
import math
from pathlib import Path
from statistics import median
import sys


def read(path):
    return json.loads(path.read_text(encoding='utf-8')) if path.is_file() and path.stat().st_size else {}


def throughput(path):
    with path.open(encoding='utf-8') as source:
        rows = list(csv.DictReader(source))
    sizes = [int(row['kafka_end']) for row in rows if row.get('kafka_end')]
    high = max(sizes, default=0)
    rates = []
    for index in range(20, len(rows)):
        row, before = rows[index], rows[index - 20]
        if not row.get('kafka_end') or not 0.1 * high <= int(row['kafka_end']) <= 0.9 * high:
            continue
        values = [x.get('kafka_consumer_records') for x in rows[index - 20:index + 1]]
        if all(values):
            counts = list(map(int, values))
            if all(a <= b for a, b in zip(counts, counts[1:])):
                elapsed = (int(row['time_ms']) - int(before['time_ms'])) / 1000
                if elapsed > 0:
                    rates.append((counts[-1] - counts[0]) / elapsed)
    pending = [int(row['pending_records']) for row in rows if row.get('pending_records')]
    return median(rates) if rates else None, max(pending) if pending else None, pending[-1] if pending else None


def hot_latency(path):
    if not path.is_file():
        return 0, None
    with path.open(encoding='utf-8') as source:
        values = sorted(int(row['latency_ms']) for row in csv.DictReader(source))
    return len(values), values[math.ceil(0.95 * len(values)) - 1] if values else None


def main(directory):
    rows = []
    for rate in (500, 1000, 5000, 10000):
        folder = directory / f'load{rate}'
        sent = read(folder / 'sent.json')
        latency = read(folder / 'latency.json')
        checkpoint = read(folder / 'checkpoint.json') or read(folder / 'checkpoint-before-final.json')
        telemetry = folder / 'throughput.csv'
        steady, peak, last = throughput(telemetry) if telemetry.is_file() else (None, None, None)
        hot_count, hot_p95 = hot_latency(folder / 'hot-latency.csv')
        rows.append({'target_behaviors_per_second': rate, 'complete': (folder / 'completed.log').is_file(),
                     'behaviors_sent': sent.get('sent_events'), 'sending_seconds': sent.get('seconds'),
                     'actual_behaviors_per_second': sent['sent_events'] / sent['seconds'] if sent else None,
                     'steady_kafka_records_per_second': steady, 'peak_pending': peak, 'last_pending': last,
                     'p50_ms': latency.get('p50_ms'), 'p95_ms': latency.get('p95_ms'), 'p99_ms': latency.get('p99_ms'),
                     'sample_count': latency.get('sent'), 'missing_snapshots': latency.get('missing'),
                     'over_3s_share': latency.get('timeout_rate'),
                     'hot_windows': hot_count, 'hot_p95_ms': hot_p95,
                     'checkpoint_offsets_aligned': bool(checkpoint) and checkpoint['kafka_end_by_partition'] ==
                     checkpoint['checkpoint_offset_by_partition']})
    with (directory / 'capacity.csv').open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    result = {'capacity': rows, 'quality': read(directory / 'quality' / 'hit-summary.json')}
    (directory / 'summary.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    main(Path(sys.argv[1]))
