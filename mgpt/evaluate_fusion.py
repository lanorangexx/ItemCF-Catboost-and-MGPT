"""Score both rankers on the same candidates from the official project test export."""

import argparse
import json
import math
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds
import torch

from prepare import WINDOWS
from train import batch_inputs, load_model, read_split, score_candidate_ids


def read_rows(path):
    if path.suffix in {".json", ".jsonl"}:
        raw = path.read_text()
        if raw.lstrip().startswith("["):
            return json.loads(raw)
        return [json.loads(line) for line in raw.splitlines() if line.strip()]
    table = ds.dataset(path, format="parquet", ignore_prefixes=[".", "_"])
    return table.to_table(filter=ds.field("algorithm") == "full", columns=[
        "algorithm", "user_id", "query_ts", "window_seconds", "labels", "top", "candidates",
    ]).to_pylist()


def match_queries(rows, records, windows=WINDOWS):
    def key(row):
        return row["user_id"], row["query_ts"]

    exported = {}
    for row in rows:
        if row["algorithm"] != "full":
            continue
        identity = (*key(row), row["window_seconds"])
        if identity in exported:
            raise ValueError(f"Duplicate original query and window: {identity}")
        exported[identity] = row
    if len(exported) != len(records) * len(windows):
        raise ValueError(f"Expected {len(records) * len(windows)} CatBoost rows, got {len(exported)}")

    candidates = []
    for record in records:
        identity = key(record)
        rows = [exported[(*identity, seconds)] for seconds in windows]
        ranked = rows[0]["candidates"]
        if len(set(ranked)) != len(ranked):
            raise ValueError(f"Duplicate candidates at {identity}")
        for seconds, row in zip(windows, rows, strict=True):
            if set(row["labels"]) != set(record[f"buy_{seconds}"]):
                raise ValueError(f"Different purchase labels at {identity} window {seconds}")
            if row["candidates"] != ranked or row["top"] != ranked[:10]:
                raise ValueError(f"The stored candidates do not preserve the CatBoost order at {identity}")
        candidates.append(ranked)
    return candidates


def metrics(rankings, records, windows=WINDOWS):
    sums = {seconds: np.zeros(3, dtype=np.float64) for seconds in windows}
    counts = dict.fromkeys(windows, 0)
    discount = [1 / math.log2(rank + 2) for rank in range(10)]
    for ranking, query in zip(rankings, records, strict=True):
        for seconds in windows:
            labels = set(query[f"buy_{seconds}"])
            if not labels:
                continue
            ranks = [rank for rank, item in enumerate(ranking) if item in labels]
            sums[seconds] += (bool(ranks), len(ranks) / len(labels),
                              sum(discount[rank] for rank in ranks) / sum(discount[:len(labels)]))
            counts[seconds] += 1
    return {str(seconds): {"valid_queries": counts[seconds], **{
        metric: float(value / counts[seconds]) if counts[seconds] else None
        for metric, value in zip(("hit_rate", "recall", "ndcg"), sums[seconds])}}
        for seconds in windows}


def candidate_coverage(candidates, records, windows):
    coverage = {}
    for seconds in windows:
        fractions = []
        for items, query in zip(candidates, records, strict=True):
            labels = set(query[f"buy_{seconds}"])
            if labels:
                fractions.append(len(labels.intersection(items)) / len(labels))
        coverage[str(seconds)] = {
            "mean_candidate_recall": float(np.mean(fractions)) if fractions else None,
            "queries_with_covered_purchase": sum(fraction > 0 for fraction in fractions),
        }
    return coverage


@torch.inference_mode()
def rank_common(model, matrix, encoded_candidates, catalog, device, batch_size):
    output = []
    for start in range(0, len(encoded_candidates), batch_size):
        chunk = encoded_candidates[start:start + batch_size]
        width = max(10, max((len(row) for row in chunk), default=0))
        padded = np.zeros((len(chunk), width), dtype=np.int64)
        for row, ids in enumerate(chunk):
            padded[row, :len(ids)] = ids
        candidates = torch.from_numpy(padded).to(device)
        batch = batch_inputs(matrix, slice(start, start + len(chunk)), device)
        scores = score_candidate_ids(model, batch, candidates).cpu().numpy()
        for ids, values in zip(chunk, scores, strict=True):
            values = values[:len(ids)]
            if not np.isfinite(values).all():
                raise FloatingPointError("Non-finite M-GPT score in the shared candidate pool")
            raw = catalog[np.asarray(ids, dtype=np.int64) - 1]
            order = np.lexsort((raw, -values))[:10]
            output.append(raw[order].tolist())
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("queries", type=Path, help="Original official test/queries Parquet or JSONL export")
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--batch-size", type=int, default=32)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("batch size must be positive")

    matrix, records = read_split(args.data, "test")
    exported = read_rows(args.queries)
    windows = tuple(sorted({row["window_seconds"] for row in exported if row["algorithm"] == "full"}))
    if not windows or not set(windows).issubset(WINDOWS):
        raise ValueError(f"Unsupported or missing evaluation windows: {windows}")
    ranked = match_queries(exported, records, windows)
    with np.load(args.data / "train.npz") as data:
        catalog = data["catalog"]
    ids = {int(item): index for index, item in enumerate(catalog, 1)}
    common = [[item for item in ranking if item in ids] for ranking in ranked]
    encoded = [[ids[item] for item in ranking] for ranking in common]
    if any(set(query["blocked"]).intersection(items) for query, items in zip(records, encoded, strict=True)):
        raise ValueError("An original candidate was in the query's recently purchased item exclusion list")

    torch.set_num_threads(8)
    device = torch.device(args.device)
    model = load_model(len(catalog), args.checkpoint, device)
    mgpt = rank_common(model, matrix, encoded, catalog, device, args.batch_size)
    catboost = [items[:10] for items in common]
    report = {"queries": len(records), "windows_seconds": windows,
              "checkpoint": str(args.checkpoint.resolve()),
              "mean_original_candidates": float(np.mean(list(map(len, ranked)))),
              "mean_shared_candidates": float(np.mean(list(map(len, common)))),
              "original_candidate_coverage": candidate_coverage(ranked, records, windows),
              "shared_candidate_coverage": candidate_coverage(common, records, windows),
              "catboost_original": metrics([items[:10] for items in ranked], records, windows),
              "catboost_shared": metrics(catboost, records, windows),
              "mgpt_shared": metrics(mgpt, records, windows)}
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "metrics.json").write_text(json.dumps(report, indent=2) + "\n")
    rows = [{"user_id": query["user_id"], "query_ts": query["query_ts"], "candidates": items,
             "catboost_top10": project_top, "mgpt_top10": model_top}
            for query, items, project_top, model_top in zip(records, common, catboost, mgpt, strict=True)]
    with (args.output / "queries.jsonl").open("w") as stream:
        for row in rows:
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
