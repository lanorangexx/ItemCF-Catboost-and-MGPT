"""Reconstruct hot lists from the immutable capacity input, without stream watermarks."""

from collections import defaultdict
import json
import math
from pathlib import Path
import sys

from taobao_rec.recommender import WEIGHTS, window_heat
from taobao_rec.store import Store, config


def expected_lists(directory):
    manifest = json.loads((directory / "manifest.jsonl").read_text(encoding="utf-8"))
    actions = {action: i for i, action in enumerate(WEIGHTS)}
    by_minute = defaultdict(dict)
    with (directory / "events.jsonl").open(encoding="utf-8") as source:
        for line in source:
            event = json.loads(line)
            ts, item = event["event_ts"], event["item_id"]
            minute = by_minute[ts // 60]
            entry = minute.setdefault(item, [0, 0, 0, 0, -1, 0])
            entry[actions[event["behavior"]]] += 1
            moment = (ts, -event["category_id"])
            if moment > (entry[4], entry[5]):
                entry[4], entry[5] = moment

    result = {}
    for end in range((manifest["from_ts"] + 35 * 60 + 59) // 60, manifest["until_ts"] // 60 + 1):
        recent = {}
        for minute in range(end - 5, end):
            for item, bucket in by_minute.get(minute, {}).items():
                counts = recent.setdefault(item, [0, 0, 0, 0, -1, 0])
                for i in range(4):
                    counts[i] += bucket[i]
                if (bucket[4], bucket[5]) > (counts[4], counts[5]):
                    counts[4], counts[5] = bucket[4], bucket[5]
        previous = [by_minute.get(k, {}) for k in range(end - 35, end - 5)]
        candidates = []
        for item, counts in recent.items():
            if sum(counts[:4]) < 5:
                continue
            before = [0, 0, 0, 0]
            for bucket in previous:
                entry = bucket.get(item)
                if entry:
                    for i in range(4):
                        before[i] += entry[i]
            values = tuple(counts[:4])
            candidates.append((window_heat(values, before), -item, -counts[5], values))
        candidates.sort(reverse=True)
        result[end * 60] = [{"item_id": -item, "category_id": category, "score": score,
                            "counts": dict(zip(WEIGHTS, counts))}
                           for score, item, category, counts in candidates[:100]]
    return result


def main(input_directory, output, runs):
    expected = expected_lists(input_directory)
    report = {}
    db = Store(config())
    try:
        for run in runs:
            observed = {row["window_end"]: json.loads(row["payload"]) for row in db.query(
                "SELECT window_end,payload FROM item_hot_snapshot WHERE run_id=%s", (run,))}
            common = expected.keys() & observed.keys()
            different = []
            for window in sorted(common):
                target, actual = expected[window], observed[window]
                if len(target) != len(actual) or any(
                    any(x[key] != y[key] for key in ("item_id", "category_id", "counts"))
                    or not math.isclose(x["score"], y["score"], rel_tol=1e-12)
                    for x, y in zip(target, actual)
                ):
                    different.append(window)
            report[run] = {"expected_windows": len(expected), "actual_windows": len(observed),
                           "missing": sorted(expected.keys() - observed.keys()),
                           "extra": sorted(observed.keys() - expected.keys()), "changed": different,
                           "score_relative_tolerance": 1e-12,
                           "minimum_top100_overlap": min((len({x["item_id"] for x in expected[k]} &
                                                              {x["item_id"] for x in observed[k]}) for k in common),
                                                         default=0)}
    finally:
        db.close()
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3:])
