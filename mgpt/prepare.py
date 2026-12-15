"""Prepare the project queries and M-GPT sequences from the raw Tianchi archive."""

import argparse
import ctypes
from ctypes.util import find_library
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import struct
from zipfile import ZipFile

import numpy as np
import pyarrow as pa
from pyarrow import compute as pc, csv


SHANGHAI = timezone(timedelta(hours=8))
ACTIONS = {"buy": 1, "cart": 2, "pv": 3, "fav": 4}
HISTORY = 199  # The official attention layers take 200 positions, including the mask.
WINDOWS = (1800, 7200)


def midnight(day):
    return int(datetime.fromisoformat(day).replace(tzinfo=SHANGHAI).timestamp())


RAW_START = midnight("2017-11-25")
TEST_START = midnight("2017-12-02")
TEST_END = midnight("2017-12-04")


def read_events(path):
    fields = ("user", "item", "category", "action", "time")
    types = {name: pa.int64() if name != "action" else pa.string() for name in fields}
    users, items, times, actions = [], [], [], []
    with ZipFile(path) as archive, archive.open("UserBehavior.csv") as stream:
        batches = csv.open_csv(
            stream, read_options=csv.ReadOptions(column_names=fields, block_size=32 << 20),
            convert_options=csv.ConvertOptions(column_types=types),
        )
        for batch in batches:
            user, item, category, action, time = batch.columns
            behavior = pc.index_in(action, value_set=pa.array(list(ACTIONS)))
            ok = pc.and_(pc.greater_equal(time, RAW_START), pc.less(time, TEST_END))
            for column in (user, item, category):
                ok = pc.and_(ok, pc.greater_equal(column, 0))
            ok = pc.and_(ok, pc.is_valid(behavior))
            users.append(np.asarray(pc.filter(user, ok), dtype=np.int32))
            items.append(np.asarray(pc.filter(item, ok), dtype=np.int32))
            times.append(np.asarray(pc.filter(time, ok), dtype=np.int32))
            actions.append(np.asarray(pc.filter(behavior, ok), dtype=np.uint8) + 1)
    user, item, time, action = map(np.concatenate, (users, items, times, actions))
    order = np.lexsort((time, user))
    return user[order], item[order], time[order], action[order]


def query_keys(user, time, start, end, limit):
    # Spark xxhash64 hashes the little-endian long, then hashes the string with that seed.
    xxhash = ctypes.CDLL(find_library("xxhash")).XXH64
    xxhash.argtypes = (ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint64)
    xxhash.restype = ctypes.c_uint64

    def spark_hash(identity, salt):
        seed = xxhash(struct.pack("<q", identity), 8, 42)
        return ctypes.c_int64(xxhash(salt, len(salt), seed)).value

    eligible = (time >= start - 300) & (time < end - 7200) & (time % 1800 >= 1500)
    pairs = np.unique(np.column_stack((user[eligible], time[eligible] // 1800 + 1)), axis=0)
    users = {}
    for identity, tick in pairs.tolist():
        if identity not in users:
            users[identity] = (spark_hash(identity, b"phase") % 4, [])
        phase, ticks = users[identity]
        if tick % 4 == phase:
            ticks.append(tick)
    selected = sorted((identity for identity, (_, ticks) in users.items() if ticks),
                      key=lambda identity: (spark_hash(identity, b"sample"), identity))[:limit]
    return [(identity, tick * 1800) for identity in sorted(selected) for tick in users[identity][1]]


def encode_history(items, actions, item_row, action_row):
    items, actions = items[-HISTORY:], actions[-HISTORY:]
    item_row[:len(items)] = items
    action_row[:len(items)] = actions


def evaluation_rows(path, user, item, time, action, mapped, start, end):
    queries = query_keys(user, time, start, end, 5000)
    identities = np.asarray([identity for identity, _ in queries], dtype=user.dtype)
    left_edges = np.searchsorted(user, identities)
    right_edges = np.searchsorted(user, identities, side="right")
    sequences = np.zeros((len(queries), HISTORY), dtype=np.int32)
    behaviors = np.zeros_like(sequences, dtype=np.uint8)
    records = []
    for index, (identity, query) in enumerate(queries):
        first = left_edges[index]
        last = right_edges[index]
        timeline = time[first:last]
        begin, past, instant, future = first + np.searchsorted(
            timeline, (query - 86400, query, query + WINDOWS[0], query + WINDOWS[1]),
        )
        current = mapped[begin:past] != 0
        encode_history(mapped[begin:past][current], action[begin:past][current],
                       sequences[index], behaviors[index])
        purchases = action[past:future] == ACTIONS["buy"]
        raw_labels = item[past:future][purchases]
        now = int(np.searchsorted(timeline, query - 1800)) + first
        blocked = mapped[now:past][action[now:past] == ACTIONS["buy"]]
        records.append({"user_id": identity, "query_ts": query,
                        "buy_1800": np.unique(raw_labels[:np.count_nonzero(purchases[:instant - past])]).tolist(),
                        "buy_7200": np.unique(raw_labels).tolist(),
                        "blocked": np.unique(blocked[blocked > 0]).tolist()})
    np.savez(path.with_suffix(".npz"), items=sequences, actions=behaviors)
    path.with_suffix(".json").write_text(json.dumps(records, separators=(",", ":")) + "\n")
    return {"queries": len(records), **{f"with_buy_{seconds}": sum(bool(row[f"buy_{seconds}"])
                                                        for row in records) for seconds in WINDOWS}}


def training_rows(path, user, item, time, action, cutoff, min_users, max_users):
    before = time < cutoff
    # As with the project's ItemCF eligibility, require support from distinct training users.
    pairs = np.unique((item[before].astype(np.int64) << 32) | user[before])
    item_ids, support = np.unique(pairs >> 32, return_counts=True)
    catalog = item_ids[support >= min_users].astype(np.int32)
    lookup = np.zeros(int(item.max()) + 1, dtype=np.int32)
    lookup[catalog] = np.arange(1, len(catalog) + 1, dtype=np.int32)
    mapped = lookup[item]
    positions = np.flatnonzero(before & (action == ACTIONS["buy"]) & (mapped > 0))
    buyers, starts = np.unique(user[positions], return_index=True)
    latest = positions[np.r_[starts[1:] - 1, len(positions) - 1]]
    if max_users and len(buyers) > max_users:
        selection = np.sort(np.random.default_rng(2020).choice(len(buyers), max_users, replace=False))
        latest, buyers = latest[selection], buyers[selection]
    first_positions = np.searchsorted(user, buyers)
    sequences = np.zeros((len(latest), HISTORY), dtype=np.int32)
    behaviors = np.zeros_like(sequences, dtype=np.uint8)
    labels = mapped[latest]
    keep = np.ones(len(latest), dtype=bool)
    for index, (first, target) in enumerate(zip(first_positions, latest)):
        # A same-second event has no reliable position before the training target.
        stop = first + int(np.searchsorted(time[first:target + 1], time[target]))
        valid = mapped[first:stop] > 0
        keep[index] = valid.any()
        encode_history(mapped[first:stop][valid], action[first:stop][valid],
                       sequences[index], behaviors[index])
    popularity = np.bincount(mapped[before], minlength=len(catalog) + 1)
    popularity[0] = 0
    np.savez(path, items=sequences[keep], actions=behaviors[keep], labels=labels[keep],
             catalog=catalog, popularity=popularity)
    return mapped, {"training_queries": int(keep.sum()), "catalog_items": len(catalog), "cutoff": cutoff,
                    "min_training_users_per_item": min_users, "max_training_users": max_users}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--min-users", type=int, default=20)
    parser.add_argument("--max-training-users", type=int, default=147894)
    args = parser.parse_args()
    if args.min_users < 1 or args.max_training_users < 0:
        parser.error("min users must be positive and max training users must be non-negative")
    args.output.mkdir(parents=True, exist_ok=False)
    user, item, time, action = read_events(args.archive)
    print(f"Clean events: {len(user):,}", flush=True)
    mapped, summary = training_rows(args.output / "train.npz", user, item, time, action,
                                    TEST_START, args.min_users, args.max_training_users)
    summary["clean_events"] = len(user)
    summary["test"] = evaluation_rows(args.output / "test", user, item, time, action,
                                     mapped, TEST_START, TEST_END)
    (args.output / "manifest.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
