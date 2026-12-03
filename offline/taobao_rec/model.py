"""Versioned Spark ItemCF, implicit ALS and profile artifacts."""
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

from taobao_rec.batch import weight, with_sessions, write_table

PENALTIES = (0, 10, 20)
MAX_INT = 2147483647


def top(frame, ordering, count, groups=()):
    rank = Window.partitionBy(*groups).orderBy(*ordering)
    return frame.withColumn("rank", F.row_number().over(rank)).where(F.col("rank") <= count)


def catalog_of(events):
    counts = events.groupBy("item_id").agg(F.countDistinct("user_id").alias("users"))
    categories = top(
        events.groupBy("item_id", "category_id").count(),
        (F.desc("count"), F.asc("category_id")), 1, ("item_id",),
    ).select("item_id", "category_id")
    return counts.join(categories, "item_id")


def session_neighbors(spark, history, catalog, args):
    eligible = catalog.where(F.col("users") >= args.min_users)
    seeds = eligible.orderBy(F.desc("users"), "item_id").limit(args.seed_limit).select("item_id")
    percentiles = eligible.approxQuantile("users", [0.5, 0.9], 0.001)
    if not percentiles:
        percentiles = [0.0, 0.0]
    groups = ("user_id", "session_id")
    strongest = with_sessions(history).join(eligible.select("item_id"), "item_id").groupBy(
        *groups, "item_id"
    ).agg(F.max(F.struct(weight().alias("weight"), "event_ts")).alias("action"))
    items = top(strongest, (F.desc("action.event_ts"), "item_id"), args.session_limit, groups)
    sessions = items.groupBy(*groups).agg(F.collect_list(F.struct("item_id", "action")).alias("items"))
    sessions = sessions.where(F.size("items") >= 2)
    expanded = sessions.select(F.explode("items").alias("i"), "items")
    pairs = expanded.select("i", F.explode("items").alias("j")).where(
        F.col("i.item_id") < F.col("j.item_id")
    ).select(
        F.col("i.item_id").alias("a"), F.col("j.item_id").alias("b"),
        (F.sqrt(F.col("i.action.weight") * F.col("j.action.weight"))
         * F.exp(-F.abs(F.col("i.action.event_ts") - F.col("j.action.event_ts")) / 1800.0)).alias("contribution"),
    )
    co = pairs.groupBy("a", "b").agg(F.count("*").alias("common"), F.sum("contribution").alias("contribution"))
    co = co.where(F.col("common") >= args.min_common)
    totals = items.groupBy("item_id").agg(
        F.count("*").alias("sessions"), F.sum("action.weight").alias("action_weight")
    )
    left = totals.select(F.col("item_id").alias("a"), F.col("sessions").alias("n_a"),
                         F.col("action_weight").alias("w_a"))
    right = totals.select(F.col("item_id").alias("b"), F.col("sessions").alias("n_b"),
                          F.col("action_weight").alias("w_b"))
    scores = co.join(left, "a").join(right, "b").select(
        "a", "b", "common",
        (F.col("common") / F.sqrt(F.col("n_a") * F.col("n_b").cast("double"))).alias("standard"),
        (F.col("contribution") / F.sqrt(F.col("w_a") * F.col("w_b").cast("double"))
         * F.col("common") / (F.col("common") + 20.0)).alias("weighted"),
    )
    directions = F.array(
        F.struct(F.col("a").alias("seed_id"), F.col("b").alias("item_id")),
        F.struct(F.col("b").alias("seed_id"), F.col("a").alias("item_id")),
    )
    directed = scores.select("common", "standard", "weighted", F.explode(directions).alias("pair")).select(
        "common", "standard", "weighted", "pair.*"
    ).join(seeds.selectExpr("item_id AS seed_id"), "seed_id").join(eligible.select("item_id", "users"), "item_id")
    variants = F.array(F.lit(-1), *[F.lit(p) for p in PENALTIES])
    indexed = directed.withColumn("penalty", F.explode(variants)).withColumn(
        "algorithm", F.when(F.col("penalty") < 0, "standard").otherwise(
            F.concat(F.lit("itemcf-"), F.col("penalty"))
        )
    ).withColumn(
        "score", F.when(F.col("penalty") < 0, F.col("standard")).otherwise(F.col("weighted"))
    ).withColumn(
        "selection_score", F.col("score") * (
            1 - F.greatest(F.col("penalty"), F.lit(0)) / 100.0
            * F.least(F.lit(1.0), F.greatest(F.lit(0.0), F.log2((1.0 + F.col("users")) / (1 + percentiles[1]))))
        )
    )
    neighbors = top(indexed, (F.desc("selection_score"), "item_id"), 40, ("algorithm", "seed_id"))
    write_table(neighbors.select("algorithm", "seed_id", "item_id", "score", "common", "rank"),
                args.output + "/neighbors", ("algorithm",))
    return percentiles


def daily_actions(events):
    return events.groupBy("user_id", "item_id", "event_date", "behavior").agg(
        F.max(F.struct("event_ts", "category_id")).alias("last")
    ).select("user_id", "item_id", "event_date", "behavior", "last.*").withColumn("weight", weight())


def history_tables(spark, history, actions, catalog, args):
    cutoff = args.cutoff
    recent = actions.where(F.col("event_ts") >= cutoff - 7 * 86400)
    categories = recent.groupBy("user_id", "category_id").agg(
        F.sum(F.col("weight") * F.pow(2.0, (F.col("event_ts") - cutoff) / 259200.0)).alias("score")
    )
    categories = top(categories, (F.desc("score"), "category_id"), 8, ("user_id",))
    categories = categories.withColumn("score", F.col("score") / F.sum("score").over(Window.partitionBy("user_id")))
    prefs = categories.groupBy("user_id").agg(F.sort_array(F.collect_list(
        F.struct("rank", "category_id", "score")
    )).alias("preferences"))
    items = actions.where(F.col("event_ts") >= cutoff - 86400).groupBy("user_id", "item_id").agg(
        F.sum(F.col("weight") * F.pow(2.0, (F.col("event_ts") - cutoff) / 21600.0)).alias("score"),
        F.max("event_ts").alias("last_ts"),
    )
    items = top(items, (F.desc("score"), F.desc("last_ts"), "item_id"), 5, ("user_id",))
    seeds = items.groupBy("user_id").agg(F.sort_array(F.collect_list(
        F.struct("rank", "item_id", "score", "last_ts")
    )).alias("seeds"))
    write_table(prefs.join(seeds, "user_id", "full"), args.output + "/profiles")
    popular = history.where(F.col("event_ts") >= cutoff - 86400).groupBy("item_id").agg(
        F.sum(weight()).cast("double").alias("score"),
        *[F.sum((F.col("behavior") == behavior).cast("long")).alias(behavior)
          for behavior in ("pv", "fav", "cart", "buy")],
    ).join(catalog.select("item_id", "category_id"), "item_id")
    category = top(popular, (F.desc("score"), "item_id"), 20, ("category_id",)).withColumn("scope", F.lit("category"))
    global_window = Window.orderBy(F.desc("score"), "item_id")
    global_top = popular.orderBy(F.desc("score"), "item_id").limit(400)
    global_top = global_top.withColumn("rank", F.row_number().over(global_window)).withColumn("scope", F.lit("global"))
    write_table(category.unionByName(global_top), args.output + "/prior", ("scope",))


def encode_als_ids(ratings, original, als_id):
    if ratings.agg(F.max(original)).first()[0] <= MAX_INT:
        mapping = ratings.select(original).distinct().withColumn(als_id, F.col(original).cast("int"))
    else:
        ids = ratings.select(original).distinct().sort(original).rdd.map(lambda row: row[0]).zipWithIndex()
        mapping = ratings.sparkSession.createDataFrame(
            ids, f"{original} long, {als_id} long"
        ).withColumn(als_id, F.col(als_id).cast("int"))
    return ratings.join(mapping, original), mapping


def fit_als(spark, actions, catalog, args):
    directory = catalog.orderBy(F.desc("users"), "item_id").limit(args.als_limit).select("item_id")
    ratings = actions.join(F.broadcast(directory), "item_id").groupBy("user_id", "item_id").agg(
        F.log1p(F.sum("weight")).cast("float").alias("strength")
    ).persist(StorageLevel.DISK_ONLY)
    try:
        if not ratings.take(1):
            raise ValueError("ALS has no interactions before cutoff")
        r, users = encode_als_ids(ratings, "user_id", "als_user")
        r, items = encode_als_ids(r, "item_id", "als_item")
        write_table(users, args.output + "/als_user_ids")
        write_table(items, args.output + "/als_item_ids")
        fitter = ALS(
            userCol="als_user", itemCol="als_item", ratingCol="strength", implicitPrefs=True,
            rank=args.als_rank, maxIter=args.als_iters, regParam=0.1, alpha=10.0,
            numUserBlocks=args.als_blocks, numItemBlocks=args.als_blocks, seed=41, coldStartStrategy="drop",
        )
        model = fitter.fit(r.select("als_user", "als_item", "strength"))
        model.write().save(args.output + "/als_model")
        write_table(model.userFactors.withColumnRenamed("id", "als_user").join(users, "als_user")
                    .select("user_id", "features"), args.output + "/user_factors")
        write_table(model.itemFactors.withColumnRenamed("id", "als_item").join(items, "als_item")
                    .select("item_id", "features"), args.output + "/item_factors")
    finally:
        ratings.unpersist()


def build_low_rank(spark, args):
    import faiss
    import numpy as np

    rows = list(spark.read.parquet(args.model + "/item_factors").orderBy("item_id").toLocalIterator())
    ids = [row.item_id for row in rows]
    vectors = np.ascontiguousarray([row.features for row in rows], dtype="float32")
    valid = np.isfinite(vectors).all(axis=1) & (np.linalg.norm(vectors, axis=1) > 0)
    ids = [item for item, accepted in zip(ids, valid) if accepted]
    vectors = np.ascontiguousarray(vectors[valid])
    result = []
    if len(vectors):
        faiss.omp_set_num_threads(args.threads)
        faiss.normalize_L2(vectors)
        index = faiss.IndexFlatIP(vectors.shape[1])
        index.add(vectors)
        for start in range(0, len(ids), 512):
            scores, indices = index.search(vectors[start:start + 512], min(11, len(ids)))
            for position, (values, matches) in enumerate(zip(scores, indices), start):
                neighbors = sorted(
                    ((ids[j], float(score)) for j, score in zip(matches, values)
                     if j >= 0 and j != position and score > 0),
                    key=lambda pair: (-pair[1], pair[0]),
                )[:10]
                result.extend(("low-rank", ids[position], item, score, 0, rank)
                              for rank, (item, score) in enumerate(neighbors, 1))
    frame = spark.createDataFrame(result, "algorithm string, seed_id long, item_id long, score double, common long, rank int")
    write_table(frame, args.model + "/low_rank")


def train(spark, args):
    events = spark.read.parquet(args.events).where(F.col("event_ts") < args.cutoff).persist(StorageLevel.DISK_ONLY)
    actions = daily_actions(events).persist(StorageLevel.DISK_ONLY)
    catalog = catalog_of(events).persist(StorageLevel.DISK_ONLY)
    try:
        quantiles = session_neighbors(spark, events, catalog, args)
        median = catalog.approxQuantile("users", [0.5], 0.001)[0]
        catalog = catalog.withColumn("long_tail", F.col("users") <= median).withColumn(
            "eligible_long_tail", (F.col("users") >= args.min_users) & (F.col("users") <= quantiles[0])
        )
        write_table(catalog, args.output + "/catalog")
        history_tables(spark, events, actions, catalog, args)
        fit_als(spark, actions, catalog, args)
        spark.createDataFrame(
            [(args.model_version, args.data_version, args.cutoff, args.min_users, args.min_common,
              args.seed_limit, args.als_limit, args.als_rank)],
            "model_version string, data_version string, cutoff long, min_users int, min_common int, "
            "seed_limit int, als_limit int, als_rank int",
        ).coalesce(1).write.mode("errorifexists").json(args.output + "/manifest")
    finally:
        events.unpersist()
        actions.unpersist()
        catalog.unpersist()
