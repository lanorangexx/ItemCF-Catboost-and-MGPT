"""Verify ordered minute snapshots against the previous implementation."""
import argparse
import json
from pathlib import Path

from taobao_rec.store import Store, config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True)
    parser.add_argument('--baseline', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    db = Store(config())
    try:
        def load(run):
            return {r['window_end']: json.loads(r['payload']) for r in db.query(
                'SELECT window_end,payload FROM item_hot_snapshot WHERE run_id=%s', (run,))}

        actual = load(args.run)
        baseline = load(args.baseline)
    finally:
        db.close()
    report = {'run': args.run, 'baseline': args.baseline, 'actual_windows': len(actual),
              'baseline_windows': len(baseline), 'missing': sorted(baseline.keys() - actual.keys()),
              'extra': sorted(actual.keys() - baseline.keys()),
              'changed': sorted(t for t in actual.keys() & baseline.keys() if actual[t] != baseline[t])}
    args.output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report), flush=True)
    if not baseline or any(report[key] for key in ('missing', 'extra', 'changed')):
        raise ValueError('Optimized hot ranking differs from its historical replay reference')


if __name__ == '__main__':
    main()
