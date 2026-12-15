"""Rank one eligible two-hour purchase against 279 popularity-sampled products."""

import argparse
import json
from pathlib import Path

import numpy as np
import torch

from train import batch_inputs, load_model, read_split, score_candidate_ids


NEGATIVES = 279
DRAWS = 5
SEED = 2020


def eligible_queries(records, catalog):
    encoded = {int(item): index for index, item in enumerate(catalog, 1)}
    selected = []
    for index, record in enumerate(records):
        labels = record["buy_7200"]
        if len(labels) == 1:
            target = encoded.get(labels[0])
            if target is not None and target not in record["blocked"]:
                selected.append((index, target))
    return selected


def sample_pools(selected, records, popularity):
    if np.count_nonzero(popularity) < NEGATIVES:
        raise ValueError(f"Popularity sampling requires at least {NEGATIVES} supported items")
    weights = popularity.astype(np.float64)
    weights /= weights.sum()
    rng = np.random.default_rng(SEED)
    banks = [rng.choice(len(weights), NEGATIVES, replace=False, p=weights).tolist()
             for _ in range(DRAWS)]
    pools = np.empty((len(selected), DRAWS, NEGATIVES + 1), dtype=np.int64)
    for row, (index, target) in enumerate(selected):
        excluded = {target, *records[index]["blocked"]}
        if len(weights) - 1 - len(excluded) < NEGATIVES:
            raise ValueError(f"Query {index} has fewer than {NEGATIVES} eligible negatives")
        for draw, bank in enumerate(banks):
            used = excluded.union(bank)
            pools[row, draw, 0] = target
            for position, item in enumerate(bank, 1):
                if item in excluded:
                    # Fill collisions with an unused eligible item, as in the original run.
                    while item in used:
                        item = int(rng.integers(1, len(weights)))
                    used.add(item)
                pools[row, draw, position] = item
    return pools


@torch.inference_mode()
def purchase_ranks(model, matrix, query_indices, pools, device, batch_size):
    ranks = np.empty(pools.shape[:2], dtype=np.int64)
    for start in range(0, len(query_indices), batch_size):
        stop = min(start + batch_size, len(query_indices))
        batch = batch_inputs(matrix, query_indices[start:stop], device)
        candidates = torch.as_tensor(pools[start:stop], device=device)
        scores = score_candidate_ids(model, batch, candidates.flatten(1)).reshape(candidates.shape)
        if not torch.isfinite(scores).all():
            raise FloatingPointError(f"Non-finite M-GPT score at sampled query row {start}")
        ranks[start:stop] = (1 + (scores[:, :, 1:] > scores[:, :, :1]).sum(dim=2)).cpu().numpy()
    return ranks


def summarize(ranks):
    hit = ranks <= 10
    return {"hr@10": float(hit.mean()), "ndcg@10": float((hit / np.log2(ranks + 1)).mean())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--batch-size", type=int, default=32)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("batch size must be positive")

    matrix, records = read_split(args.data, "test")
    with np.load(args.data / "train.npz") as data:
        catalog, popularity = data["catalog"], data["popularity"]
    selected = eligible_queries(records, catalog)
    if not selected:
        raise ValueError("No eligible single-purchase two-hour queries")
    pools = sample_pools(selected, records, popularity)
    query_indices = np.asarray([index for index, _ in selected], dtype=np.int64)

    torch.set_num_threads(8)
    device = torch.device(args.device)
    model = load_model(len(catalog), args.checkpoint, device)
    ranks = purchase_ranks(model, matrix, query_indices, pools, device, args.batch_size)
    report = {
        "window_seconds": 7200,
        "queries": len(selected),
        "negatives_per_query": NEGATIVES,
        "seed": SEED,
        "mean": summarize(ranks),
        "per_draw": [summarize(draw) for draw in ranks.T],
    }
    output = json.dumps(report, indent=2) + "\n"
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "metrics.json").write_text(output)
    print(output, end="", flush=True)


if __name__ == "__main__":
    main()
