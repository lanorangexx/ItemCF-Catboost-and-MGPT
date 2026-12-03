"""Prepare the compact, versioned index used by offline evaluation and publication."""
import itertools
import json
import sqlite3
from pathlib import Path

def hdfs_put(spark, source, dest):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(dest)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(path):
        raise FileExistsError(dest)
    temporary = jvm.org.apache.hadoop.fs.Path(dest + ".part")
    if fs.exists(temporary):
        raise FileExistsError(str(temporary))
    fs.copyFromLocalFile(False, False, jvm.org.apache.hadoop.fs.Path(Path(source).resolve().as_uri()), temporary)
    if not fs.rename(temporary, path):
        raise OSError(f"Could not publish {dest}")


def _json(row):
    return json.dumps(row, separators=(",", ":"), allow_nan=False)


def records(spark, model):
    from pyspark.sql import functions as F

    source = spark.read
    catalog = source.parquet(model + "/catalog")
    item_vectors = source.parquet(model + "/item_factors")
    item_rows = catalog.join(item_vectors, "item_id", "left")
    for row in item_rows.toLocalIterator():
        yield "item", row.item_id, _json([
            row.category_id, bool(row.long_tail), bool(row.eligible_long_tail), row.features,
        ])
    users = source.parquet(model + "/profiles").join(
        source.parquet(model + "/user_factors"), "user_id", "full"
    )
    for row in users.toLocalIterator():
        yield "user", row.user_id, _json([
            [(value.category_id, value.score) for value in row.preferences or []],
            [(value.item_id, value.score) for value in row.seeds or []],
            row.features,
        ])

    neighbors = source.parquet(model + "/neighbors").unionByName(source.parquet(model + "/low_rank"))
    grouped = neighbors.groupBy("algorithm", "seed_id").agg(F.sort_array(F.collect_list(
        F.struct("rank", "item_id", "score", "common")
    )).alias("items"))
    for row in grouped.toLocalIterator():
        yield row.algorithm, row.seed_id, _json([
            (item.item_id, item.score, item.rank, item.common) for item in row["items"]
        ])

    prior = source.parquet(model + "/prior")
    groups = prior.withColumn(
        "key", F.when(F.col("scope") == "global", -1).otherwise(F.col("category_id"))
    ).groupBy("key").agg(F.sort_array(F.collect_list(
        F.struct("rank", "item_id", "category_id", "score")
    )).alias("items"))
    for row in groups.toLocalIterator():
        yield "prior", row.key, _json([
            (item.item_id, item.category_id, item.score, item.rank) for item in row["items"]
        ])
    meta = spark.read.json(model + "/manifest").first().asDict()
    yield "manifest", 0, _json(meta)


def pack(spark, args):
    target = Path(args.local_file)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb"):
        pass
    with sqlite3.connect(str(target)) as db:
        db.execute("CREATE TABLE records (kind TEXT, id INTEGER, value TEXT NOT NULL, PRIMARY KEY (kind,id)) WITHOUT ROWID")
        iterator = iter(records(spark, args.model))
        while True:
            rows = list(itertools.islice(iterator, 5000))
            if not rows:
                break
            db.executemany("INSERT INTO records VALUES (?,?,?)", rows)
            db.commit()
        stats = db.execute("SELECT kind,count(*) FROM records GROUP BY kind").fetchall()
        if not stats or db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise RuntimeError("Index integrity check failed")
    hdfs_put(spark, target, args.output)
    print(f"Published index: {args.output} {stats}", flush=True)


class LocalModelIndex:
    """The read-only Spark serving index shipped with a specific model release."""

    def __init__(self, file, version):
        self.db = sqlite3.connect(Path(file).resolve().as_uri() + "?mode=ro&immutable=1",
                                  uri=True, check_same_thread=False)
        try:
            row = self.db.execute("SELECT value FROM records WHERE kind='manifest' AND id=0").fetchone()
            if not row or json.loads(row[0])["model_version"] != version:
                raise ValueError(f"Worker index {file} does not match model {version}")
        except Exception:
            self.db.close()
            raise

    def fetch(self, kind, ids):
        records = {}
        for start in range(0, len(ids), 500):
            batch = ids[start:start + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = self.db.execute(f"SELECT id,value FROM records WHERE kind=? AND id IN ({placeholders})",
                                   (kind, *batch))
            records.update((key, json.loads(value)) for key, value in rows)
        return records

    def close(self):
        self.db.close()


def read_scope(fetch, kind, keys):
    if not keys:
        return {}
    return fetch(kind, list(dict.fromkeys(keys)))


def query_model(fetch, user, events, now, hot, penalty, use_low, scorer=None, include_baseline=True):
    from taobao_rec.recommender import baseline_standard, recommend, user_state

    prefs, historical_seeds, user_factor = fetch("user", [user]).get(user, ([], [], None))
    observed = read_scope(fetch, "item", [item for item, _, _, _ in events])
    known = {item: row[0] for item, row in observed.items()}
    state = user_state(events, now, prefs, historical_seeds, known)
    seeds = [item for item, _ in state["seeds"]]
    weighted_neighbors = _neighbors(read_scope(fetch, f"itemcf-{penalty}", seeds))
    low = _neighbors(read_scope(fetch, "low-rank", seeds)) if use_low else None
    categories = sorted(state["prefs"], key=lambda category: (-state["prefs"][category], category))[:2]
    priors = fetch("prior", categories + [-1])
    category_top = {key: [(item, score, rank) for item, _, score, rank in rows]
                    for key, rows in priors.items() if key >= 0}
    global_top = [(item, category, score) for item, category, score, _ in priors.get(-1, [])]
    required = [item for item, _, _ in global_top]
    required.extend(item for item, _, _ in hot)
    required.extend(item for neighbors in (weighted_neighbors, low or {}) for rows in neighbors.values()
                    for item, _, _ in rows)
    required.extend(item for rows in category_top.values() for item, _, _ in rows)
    required.extend(item for item, _, _ in state["intent"])
    items = {**observed, **read_scope(fetch, "item", [item for item in required if item not in observed])}
    metadata = {item: row[0] for item, row in items.items()}
    factors = {item: row[3] for item, row in items.items() if row[3] is not None}
    full = recommend(state, weighted_neighbors, category_top, hot, global_top,
                     metadata, factors, user_factor, low, scorer)
    standard = None
    if include_baseline:
        standard_neighbors = _neighbors(read_scope(fetch, "standard", state["recent"][:5] or seeds))
        standard = baseline_standard(state, standard_neighbors, hot + global_top)
    return state, full, standard, global_top


def _neighbors(records):
    return {seed: [(item, score, rank) for item, score, rank, _ in rows] for seed, rows in records.items()}
