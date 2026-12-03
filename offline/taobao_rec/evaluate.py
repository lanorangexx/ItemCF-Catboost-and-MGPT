"""Time-split Spark evaluation and bounded CatBoost ranking training."""
import hashlib
import json
import math
import sqlite3
from pathlib import Path
from uuid import uuid4

from py4j.protocol import Py4JJavaError
from pyspark import SparkFiles
from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

from taobao_rec.batch import write_table, weight
from taobao_rec.index import hdfs_put, query_model
from taobao_rec.recommender import FEATURES, baseline_result

MAIN = 7200
IMMEDIATE = 1800
METHODS = ("standard_itemcf", "als", "full")


def queries_at(events, start, end, users, anchor_window=MAIN):
    ticks = (F.floor(F.col("event_ts") / 1800) * 1800 + 1800).cast("long")
    queries = events.select("user_id", "event_ts", ticks.alias("query_ts")).where(
        (F.col("query_ts") >= start) & (F.col("query_ts") + anchor_window <= end)
        & (F.col("event_ts") >= F.col("query_ts") - 300)
        & (F.pmod(F.floor(F.col("query_ts") / 1800), F.lit(4))
           == F.pmod(F.xxhash64("user_id", F.lit("phase")), F.lit(4)))
    ).select("user_id", "query_ts").distinct()
    selected = queries.select("user_id").distinct().orderBy(F.xxhash64("user_id", F.lit("sample")), "user_id").limit(users)
    return queries.join(F.broadcast(selected), "user_id")


def history_at(events, queries, start, end):
    e = events.where(F.col("event_ts").between(start - 86400, end - 1)).alias("e")
    q = queries.alias("q")
    joined = q.join(e, (F.col("q.user_id") == F.col("e.user_id")) &
                    (F.col("e.event_ts") >= F.col("q.query_ts") - 86400) &
                    (F.col("e.event_ts") < F.col("q.query_ts"))).select(
        F.col("q.user_id").alias("user_id"), "query_ts", "item_id", "category_id", "behavior", "event_ts"
    )
    latest = joined.groupBy("user_id", "query_ts", "item_id", "behavior").agg(
        F.max(F.struct("event_ts", (-F.col("category_id")).alias("neg_category"))).alias("last")
    ).select("user_id", "query_ts", "item_id", (-F.col("last.neg_category")).alias("category_id"),
             "behavior", F.col("last.event_ts").alias("event_ts"))
    return latest.groupBy("user_id", "query_ts").agg(F.collect_list(
        F.struct("item_id", "category_id", "behavior", "event_ts")
    ).alias("events"))


def future_buys(events, queries, start, end, windows):
    e = events.where((F.col("behavior") == "buy") & F.col("event_ts").between(start, end - 1)).alias("e")
    q = queries.alias("q")
    joined = q.join(e, (F.col("q.user_id") == F.col("e.user_id")) &
                    (F.col("e.event_ts") >= F.col("q.query_ts")) &
                    (F.col("e.event_ts") < F.col("q.query_ts") + max(windows))).select(
        F.col("q.user_id").alias("user_id"), "query_ts", "item_id", "event_ts"
    )
    return joined.groupBy("user_id", "query_ts").agg(
        *[F.collect_set(F.when(F.col("event_ts") < F.col("query_ts") + seconds, F.col("item_id")))
          .alias(f"buy_{seconds}") for seconds in windows]
    )


def heat_at(events, queries, start, end):
    candidates = events.where(F.col("event_ts").between(start - 2160, end - 1))
    first = (F.floor((F.col("event_ts") + 60) / 1800) * 1800 + 1800).cast("long")
    candidates = candidates.withColumn("query_ts", F.explode(F.array(first, first + 1800))).where(
        F.col("event_ts") >= F.col("query_ts") - 2160
    ).join(F.broadcast(queries.select("query_ts").distinct()), "query_ts")
    recent = F.col("event_ts") >= F.col("query_ts") - 360
    hot = candidates.groupBy("query_ts", "item_id").agg(
        F.sum(F.when(recent, 1).otherwise(0)).alias("events"),
        F.sum(F.when(recent, weight()).otherwise(0)).alias("a"),
        (F.sum(F.when(~recent, weight()).otherwise(0)) / 6.0).alias("b"),
        F.max(F.struct("event_ts", (-F.col("category_id")).alias("neg_category"))).alias("last"),
    ).where(F.col("events") >= 5)
    hot = hot.withColumn("score", F.col("a") * (1 + F.least(
        F.lit(2.0), F.greatest(F.lit(0.0), F.log((F.col("a") + 10) / (F.col("b") + 10)))
    ) * 0.5))
    window = Window.partitionBy("query_ts").orderBy(F.desc("score"), "item_id")
    return hot.withColumn("rank", F.row_number().over(window)).where(F.col("rank") <= 100).groupBy("query_ts").agg(
        F.sort_array(F.collect_list(F.struct("rank", "item_id", (-F.col("last.neg_category")).alias("category_id"),
                                             "score"))).alias("hot")
    )


def als_candidates(spark, args, queries):
    from pyspark.ml.recommendation import ALSModel

    users = spark.read.parquet(args.model + "/als_user_ids")
    items = spark.read.parquet(args.model + "/als_item_ids")
    requested = queries.select("user_id").distinct().join(users, "user_id")
    als = ALSModel.load(args.model + "/als_model")
    results = als.recommendForUserSubset(requested.select("als_user"), 280)
    exploded = results.select("als_user", F.explode("recommendations").alias("item")).select(
        "als_user", F.col("item.als_item").alias("als_item"), (-F.col("item.rating")).alias("neg_score")
    )
    ordered = exploded.join(items, "als_item").groupBy("als_user").agg(
        F.sort_array(F.collect_list(F.struct("neg_score", "item_id"))).alias("als")
    ).withColumn("als", F.transform("als", lambda row: row.item_id))
    return ordered.join(requested, "als_user").select("user_id", "als")


def fetch_from(db, kind, ids):
    rows = {}
    for start in range(0, len(ids), 500):
        batch = ids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        matches = db.execute(f"SELECT id,value FROM records WHERE kind=? AND id IN ({marks})", [kind, *batch])
        rows.update((key, json.loads(value)) for key, value in matches)
    return rows


def query_metrics(top, candidates, positives, metadata):
    hit = set(top) & positives
    tails = {item for item in positives if item in metadata and metadata[item][1]}
    eligible_tails = {item for item in positives if item in metadata and metadata[item][2]}
    return {
        "ndcg": sum(1 / math.log2(rank + 2) for rank, item in enumerate(top) if item in positives)
        / sum(1 / math.log2(rank + 2) for rank in range(min(10, len(positives)))) if positives else None,
        "recall": len(hit) / len(positives) if positives else None,
        "hit_rate": float(bool(hit)) if positives else None,
        "candidate_recall": len(set(candidates) & positives) / len(positives) if positives else None,
        "long_tail_recall": len(hit & tails) / len(positives) if positives else None,
        "long_tail_candidate_recall": len(set(candidates) & tails) / len(positives) if positives else None,
        "eligible_tail_recall": len(hit & eligible_tails) / len(positives) if positives else None,
        "long_tail_slots": sum(item in metadata and metadata[item][1] for item in top),
        "unknown_labels": len(positives - metadata.keys()),
        "als_covered_labels": sum(item in metadata and metadata[item][3] is not None for item in positives),
    }


def _score_partition(rows, index_name, penalty, use_low, ranker_name=None, training=False, full_only=False):
    index_path = Path(index_name)
    if not index_path.is_absolute():
        index_path = Path(SparkFiles.get(index_name)).absolute()
    path = index_path.as_uri()
    db = sqlite3.connect(path + "?mode=ro&immutable=1", uri=True)
    scorer = None
    if ranker_name:
        from catboost import CatBoostRanker

        learner = CatBoostRanker()
        learner.load_model(SparkFiles.get(ranker_name))
        scorer = lambda rows: learner.predict(rows, thread_count=1)
    try:
        def fetch(kind, ids):
            return fetch_from(db, kind, ids)

        manifest = fetch("manifest", [0])[0]
        for q in rows:
            user, now = q.user_id, q.query_ts
            uid = f"{user}:{now}"
            events = [tuple(event) for event in q.events or []]
            hot = [(row.item_id, row.category_id, row.score) for row in q.hot or []]
            state, full, standard, prior = query_model(fetch, user, events, now, hot, penalty, use_low, scorer)
            main = set(q.buy_7200 or [])
            if training:
                ranked = full["candidates"]
                positive = [row for row in ranked if row["item_id"] in main]
                negatives = [row for row in ranked if row["item_id"] not in main]
                if not positive or not negatives:
                    continue
                negatives = negatives[:16] + sorted(
                    negatives[16:],
                    key=lambda row: hashlib.blake2b(f"{uid}:{row['item_id']}".encode(), digest_size=8).digest(),
                )[:16]
                for row in positive + negatives:
                    yield uid, int(row["item_id"] in main), [float(value) for value in row["feature_values"]]
                continue
            als = baseline_result(getattr(q, "als", None) or [], state["bought"], hot + prior)
            top_ids = [row["item_id"] for row in full["top"]]
            full_ids = [row["item_id"] for row in full["candidates"]]
            for seconds, positives in ((MAIN, main), (IMMEDIATE, set(q.buy_1800 or []))):
                meta = fetch("item", list(positives | set(standard[0]) | set(als[0]) | set(top_ids)))
                for method, (ranking, pool) in zip(METHODS, (standard, als, (top_ids, full_ids))):
                    if full_only and method != "full":
                        continue
                    metrics = query_metrics(ranking, pool, positives, meta)
                    yield (
                        uid, user, now, manifest["model_version"], manifest["data_version"], method,
                        seconds, sorted(positives), ranking, pool,
                        json.dumps(full["top"], separators=(",", ":")) if method == "full" else None,
                        len(positives), *metrics.values(),
                    )
    finally:
        db.close()


METRIC_FIELDS = (
    "ndcg", "recall", "hit_rate", "candidate_recall", "long_tail_recall",
    "long_tail_candidate_recall", "eligible_tail_recall",
)


def prepared(spark, args, training=False):
    manifest = spark.read.json(args.model + "/manifest").first()
    if args.start < manifest.cutoff:
        raise ValueError("Evaluation or ranking training starts before the input model cutoff")
    events = spark.read.parquet(args.events)
    queries = queries_at(events, args.start, args.end, args.users).persist(StorageLevel.DISK_ONLY)
    labels = future_buys(events, queries, args.start, args.end, (MAIN, IMMEDIATE))
    history = history_at(events, queries, args.start, args.end)
    hot = heat_at(events, queries, args.start, args.end)
    frame = queries.join(history, ["user_id", "query_ts"], "left").join(
        labels, ["user_id", "query_ts"], "left"
    ).join(hot, "query_ts", "left")
    if not training and not args.full_only:
        frame = frame.join(als_candidates(spark, args, queries), "user_id", "left")
    return frame, queries


def cached_frame(spark, root, kind, key, build):
    """Publish immutable intermediates only after Spark completes the write."""
    sc = spark.sparkContext
    hadoop = sc._jvm.org.apache.hadoop.fs
    conf = sc._jsc.hadoopConfiguration()
    digest = hashlib.sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()[:24]
    destination = hadoop.Path(f"{root.rstrip('/')}/{kind}-v1-{digest}")
    success = hadoop.Path(destination, "_SUCCESS")
    fs = destination.getFileSystem(conf)
    if fs.isFile(success):
        print(f"Reusing {kind}: {destination}", flush=True)
    else:
        temporary = hadoop.Path(str(destination) + ".building-" + uuid4().hex)
        print(f"Building {kind}: {destination}", flush=True)
        try:
            build().write.parquet(str(temporary))
            context = hadoop.FileContext.getFileContext(destination.toUri(), conf)
            flags = sc._gateway.new_array(hadoop.Options.Rename, 0)
            try:
                context.rename(temporary, destination, flags)
            except Py4JJavaError:
                if not fs.isFile(success):
                    raise
        finally:
            fs.delete(temporary, True)
    return spark.read.parquet(str(destination))


def evaluate(spark, args):
    queries = None

    def build():
        nonlocal queries
        frame, queries = prepared(spark, args)
        return frame

    if args.prepared_cache:
        frame = cached_frame(spark, args.prepared_cache, "validation-input",
                             (args.events, args.model, args.start, args.end, args.users), build)
        if queries is not None:
            queries.unpersist()
            queries = None
    else:
        frame = build()
    if args.local_index:
        path = Path(args.local_index)
        if not path.is_absolute() or not path.is_file() or path.name != args.index.rsplit("/", 1)[-1]:
            raise ValueError("The local index must be an absolute path to the same model snapshot")
        index_name = str(path)
        print(f"Using worker-local index: {path}", flush=True)
    else:
        spark.sparkContext.addFile(args.index)
        index_name = args.index.rsplit("/", 1)[-1]
    ranker = args.ranker
    if ranker:
        spark.sparkContext.addFile(ranker)
    options = (index_name, args.penalty, args.low_rank, ranker.rsplit("/", 1)[-1] if ranker else None)
    schema = (
        "query_id string, user_id long, query_ts long, model_version string, data_version string, "
        "algorithm string, window_seconds int, labels array<long>, top array<long>, candidates array<long>, "
        "explanation string, label_count long, " + ", ".join(f"{col} double" for col in METRIC_FIELDS)
        + ", long_tail_slots long, unknown_labels long, als_covered_labels long"
    )
    full_only = args.full_only
    detail = spark.createDataFrame(
        frame.rdd.mapPartitions(lambda rows: _score_partition(rows, *options, full_only=full_only)), schema
    ).withColumn("date", F.to_date(F.from_unixtime("query_ts"))).persist(StorageLevel.DISK_ONLY)

    def aggregate(data, grouping):
        return data.groupBy(*grouping).agg(
            F.count("*").alias("queries"),
            F.count("ndcg").alias("valid_queries"),
            *[F.avg(name).alias(name) for name in METRIC_FIELDS],
            (F.sum("long_tail_slots") / F.sum(F.size("top"))).alias("long_tail_recommendation_share"),
            F.sum("unknown_labels").alias("unknown_labels"),
            (F.sum("als_covered_labels") / F.sum("label_count")).alias("als_label_coverage"),
        )
    try:
        write_table(detail, args.output + "/queries", ("date",))
        group = ["algorithm", "window_seconds"]
        metrics = aggregate(detail, group)
        coverage = detail.select(*group, F.explode("top").alias("item_id")).groupBy(*group).agg(
            F.countDistinct("item_id").alias("coverage")
        )
        metrics = metrics.join(coverage, group, "left")
        write_table(metrics, args.output + "/metrics")
        metrics.orderBy(*group).show(truncate=False)
    finally:
        detail.unpersist()
        if queries is not None:
            queries.unpersist()


def fit_ranker(spark, args):
    from catboost import CatBoostRanker, Pool
    import numpy as np

    queries = features = None

    def build():
        nonlocal queries, features
        frame, queries = prepared(spark, args, training=True)
        spark.sparkContext.addFile(args.index)
        options = (args.index.rsplit("/", 1)[-1], args.penalty, args.low_rank)
        labeled = frame.where(F.size("buy_7200") > 0)
        features = spark.createDataFrame(
            labeled.rdd.mapPartitions(lambda rows: _score_partition(rows, *options, training=True)),
            "query_id string, label int, feature_values array<double>",
        ).persist(StorageLevel.DISK_ONLY)
        # Choose whole groups before materializing the bounded training set.
        groups = features.groupBy("query_id").count()
        order = Window.orderBy(F.xxhash64("query_id"), "query_id")
        groups = groups.withColumn(
            "rows", F.sum("count").over(order.rowsBetween(Window.unboundedPreceding, Window.currentRow))
        )
        chosen = groups.where(F.col("rows") <= args.max_rows).select("query_id")
        return features.join(chosen, "query_id")

    x, y, group_ids = [], [], []
    try:
        if args.feature_cache:
            key = (args.events, args.model, args.index, args.start, args.end, args.users,
                   args.penalty, args.low_rank, args.max_rows)
            selected = cached_frame(spark, args.feature_cache, "ranker-features", key, build)
        else:
            selected = build()
        for row in selected.orderBy("query_id", F.desc("label"), "feature_values").toLocalIterator():
            x.append(row.feature_values)
            y.append(row.label)
            group_ids.append(row.query_id)
    finally:
        if features is not None:
            features.unpersist()
        if queries is not None:
            queries.unpersist()
    if not x:
        raise ValueError("No labeled groups with both purchased and comparison candidates")
    model = CatBoostRanker(
        loss_function="PairLogit", iterations=args.iterations, depth=args.depth, random_seed=41,
        thread_count=args.threads, verbose=False, allow_writing_files=False,
    )
    model.fit(Pool(np.array(x, dtype="float32"), y, group_id=group_ids, feature_names=list(FEATURES)))
    path = Path(args.local_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise FileExistsError(path)
    model.save_model(str(path))
    hdfs_put(spark, path, args.output)
    print(f"CatBoost pairs trained from {len(x)} rows in {len(set(group_ids))} groups", flush=True)


def validate_windows(spark, args):
    events = spark.read.parquet(args.events)
    windows = (1800, 7200, 86400)
    queries = queries_at(events, args.start, args.end, args.users, max(windows))
    labels = future_buys(events, queries, args.start, args.end, windows)
    matched = queries.join(labels, ["user_id", "query_ts"], "left")
    coverage = matched.agg(
        F.count("*").alias("queries"),
        *[F.sum(F.when(F.size(f"buy_{seconds}") > 0, 1).otherwise(0)).alias(f"with_buy_{seconds}")
          for seconds in windows],
    )
    write_table(coverage, args.output + "/window_coverage")
    coverage.show(truncate=False)
