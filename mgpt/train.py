"""Train M-GPT on the Tianchi data prepared before December 2."""

import argparse
import importlib
import json
from pathlib import Path
import random
import sys
import time
from types import ModuleType, SimpleNamespace

import numpy as np
import torch
from torch.nn import functional as F
from torch.utils.checkpoint import checkpoint


BASE = Path(__file__).resolve().parent
CONFIG = {
    "dataset": "tmall_beh", "USER_ID_FIELD": "session_id", "ITEM_ID_FIELD": "item_id",
    "ITEM_LIST_LENGTH_FIELD": "item_length", "LIST_SUFFIX": "_list", "NEG_PREFIX": "neg_",
    "MAX_ITEM_LIST_LENGTH": 200, "enable_ms": 1, "mask_ratio": 0.2, "loss_type": "CE",
    "scales": [4, 20], "user_level": [10, 2], "item_level": 3, "l_p": 4, "agg": "con",
    "agg_method": "maxpooling", "n_layers": 2, "n_heads": 2, "hidden_size": 64,
    "inner_size": 256, "hidden_dropout_prob": 0.5, "attn_dropout_prob": 0.5,
    "hidden_act": "gelu", "layer_norm_eps": 1e-12, "initializer_range": 0.02,
}


def upstream_model(catalog_size):
    # Use the model's enums without importing the RecBole trainer and its logging extras.
    checkout = BASE.parent / "artifacts" / "mgpt-upstream"
    if not (checkout / "recbole" / "model" / "sequential_recommender" / "mgpt.py").is_file():
        raise FileNotFoundError("Set up the pinned upstream checkout as shown in mgpt/README.md.")
    sys.path.insert(0, str(checkout))
    utilities = ModuleType("recbole.utils")
    utilities.__path__ = [str(checkout / "recbole" / "utils")]
    sys.modules[utilities.__name__] = utilities
    enums = importlib.import_module("recbole.utils.enum_type")
    for name in ("FeatureSource", "FeatureType", "InputType", "ModelType"):
        setattr(utilities, name, getattr(enums, name))
    utilities.set_color = lambda text, *_: text
    from recbole.model.sequential_recommender.mgpt import MGPT

    dataset = SimpleNamespace(num=lambda _: catalog_size + 1,
                              field2token_id={"item_type_list": {"0": 1}})
    return MGPT(CONFIG, dataset)


def batch_inputs(data, indices, device):
    return {key: torch.as_tensor(data[column][indices], dtype=torch.long, device=device)
            for key, column in (("item_id_list", "items"), ("item_type_list", "actions"))}


def score_candidate_ids(model, batch, candidates):
    items, actions = batch["item_id_list"], batch["item_type_list"]
    lengths = (items != 0).sum(dim=1)
    items, actions = model.reconstruct_test_data(items, lengths, actions)
    states = torch.stack([model.gather_indexes(state, lengths) for state in model(items, actions)], dim=1)
    return (states @ model.item_embedding(candidates).transpose(1, 2)).amax(dim=1)


def masked_ce(values, weights, positives):
    return F.cross_entropy(values @ weights.T, positives, reduction="sum")


def training_loss(model, batch, labels, chunk_size):
    items, positives, positions, actions = model.reconstruct_train_data(
        batch["item_id_list"], batch["item_type_list"], labels)
    states = model(items, actions)
    rows, columns = torch.where(positions > 0)
    positive_ids = positives[rows, columns]
    selected = positions[rows, columns]
    if not len(rows):
        raise ValueError("No masked training targets")
    masked_states = torch.cat([state[rows, selected] for state in states])
    targets = positive_ids.repeat(len(states))
    weight = model.item_embedding.weight
    loss = model.adj_l1 * 1e-5
    for values, ids in zip(masked_states.split(chunk_size), targets.split(chunk_size)):
        loss = loss + checkpoint(masked_ce, values, weight, ids, use_reentrant=False) / len(rows)
    return loss


def read_split(data_path, split):
    return (dict(np.load(data_path / f"{split}.npz")),
            json.loads((data_path / f"{split}.json").read_text()))


def load_model(catalog_size, checkpoint_path, device):
    model = upstream_model(catalog_size)
    model.load_state_dict(torch.load(checkpoint_path, map_location="cpu", weights_only=True))
    return model.to(device).eval()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--device", default="cuda")
    parser.add_argument("--epochs", type=int, default=6)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--loss-chunk-size", type=int, default=128)
    args = parser.parse_args()
    if min(args.epochs, args.batch_size, args.loss_chunk_size) < 1:
        parser.error("epochs, batch size and loss chunk size must be positive")

    args.output.mkdir(parents=True, exist_ok=False)
    device = torch.device(args.device)
    torch.set_num_threads(4)
    torch.set_float32_matmul_precision("high")
    torch.manual_seed(2020)
    random.seed(2020)
    rng = np.random.default_rng(2020)
    train = dict(np.load(args.data / "train.npz"))
    catalog = train["catalog"]
    model = upstream_model(len(catalog)).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=0.001)
    all_indices = rng.permutation(len(train["labels"]))
    if not len(all_indices):
        raise ValueError("No training sequences in train.npz")
    history = []
    started = time.monotonic()
    print(f"{len(all_indices):,} training rows, {len(catalog):,} items, {device}", flush=True)
    for epoch in range(1, args.epochs + 1):
        model.train()
        losses = []
        rows = rng.permutation(all_indices)
        for start in range(0, len(rows), args.batch_size):
            indices = rows[start:start + args.batch_size]
            batch = batch_inputs(train, indices, device)
            target = torch.as_tensor(train["labels"][indices], dtype=torch.long, device=device)
            optimizer.zero_grad(set_to_none=True)
            with torch.autocast(device.type, dtype=torch.bfloat16, enabled=device.type == "cuda"):
                loss = training_loss(model, batch, target, args.loss_chunk_size)
            if not torch.isfinite(loss):
                raise FloatingPointError(f"Non-finite M-GPT loss at epoch {epoch}, row {start}")
            loss.backward()
            optimizer.step()
            losses.append(loss.item())
            if len(losses) in (1, 5, 20) or len(losses) % 50 == 0:
                print(f"epoch {epoch} rows {start + len(indices):,}/{len(rows):,} "
                      f"loss {np.mean(losses[-50:]):.4f} elapsed {time.monotonic() - started:.1f}s", flush=True)
        entry = {"epoch": epoch, "mean_batch_loss": float(np.mean(losses))}
        history.append(entry)
        print(json.dumps(entry), flush=True)
        (args.output / "training.json").write_text(json.dumps(history, indent=2) + "\n")
    torch.save(model.state_dict(), args.output / "best.pt")


if __name__ == "__main__":
    main()
