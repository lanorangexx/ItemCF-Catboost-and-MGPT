"""Plot measured capacity and purchase ranking quality from distributed Flink."""
import json
from pathlib import Path
import sys

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt


def capacity(directory, rows):
    rows = [row for row in rows if row['complete']]
    if not rows:
        return
    labels = [f"{row['target_behaviors_per_second']:,}" for row in rows]
    positions = list(range(len(rows)))
    fig, (source, latency) = plt.subplots(1, 2, figsize=(10, 3.8), layout='constrained')
    source.plot(positions, [r['actual_behaviors_per_second'] for r in rows], 'o-',
                color='#287271', label='Producer · behaviors/s')
    source.plot(positions, [r['steady_kafka_records_per_second'] for r in rows], 's-',
                color='#9a4e2b', label='Flink source · records/s')
    source.set_title('Observed rate')
    source.legend(frameon=False)
    latency.plot(positions, [r['p95_ms'] / 1000 if r['p95_ms'] is not None else None for r in rows], 'o-',
                 color='#287271', label='Recommendation P95')
    latency.plot(positions, [r['hot_p95_ms'] / 1000 if r['hot_p95_ms'] is not None else None for r in rows], 's-',
                 color='#9a4e2b', label='Hot list P95')
    latency.axhline(3, color='#777777', ls='--', lw=1, label='3 s recommendation target')
    latency.set(title='End-to-end latency', ylabel='Seconds', yscale='log')
    latency.legend(frameon=False)
    for axis in (source, latency):
        axis.set_xticks(positions, labels)
        axis.set_xlabel('Target behaviors per second')
        axis.grid(axis='y', alpha=0.22)
    fig.savefig(directory / 'capacity.png', dpi=170)
    plt.close(fig)


def quality(directory, rows):
    if not rows:
        return
    rows = list(sorted(rows.items(), key=lambda row: int(row[0])))
    labels = ['HitRate@10', 'Recall@10', 'NDCG@10', 'HitRate@10 within 3 s']
    fields = ['hit', 'recall', 'ndcg', 'hit_within_3s']
    fig, axes = plt.subplots(1, len(rows), figsize=(10.5, 3.4), sharex=True, layout='constrained')
    if len(rows) == 1:
        axes = [axes]
    maximum = max((row[field] or 0 for _, row in rows for field in fields), default=0)
    bound = min(1.1, max(0.1, maximum * 1.35))
    for axis, (period, row) in zip(axes, rows):
        values = [row[field] or 0 for field in fields]
        axis.barh(labels, values, color=['#287271', '#4078a3', '#627698', '#9a4e2b'])
        for index, value in enumerate(values):
            axis.text(value + bound * 0.02, index, f'{value:.1%}', va='center', fontsize=9)
        axis.set_title(f"{int(period) // 60} min · {row['hits']}/{row['positive_queries']} hit queries")
        axis.set_xlim(0, bound)
        axis.invert_yaxis()
        axis.grid(axis='x', alpha=0.22)
        axis.set_xlabel('Mean over queries with purchases')
    fig.savefig(directory / 'actual-flink-quality.png', dpi=170)
    plt.close(fig)


def main(directory):
    summary = json.loads((directory / 'summary.json').read_text(encoding='utf-8'))
    capacity(directory, summary['capacity'])
    quality(directory, summary['quality'].get('by_window_seconds', {}))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
