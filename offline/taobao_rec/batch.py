"""Spark ingestion and historical behavior reports."""
from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

SESSION_GAP = 1800
WEIGHTS = {"pv": 1, "fav": 2, "cart": 3, "buy": 5}
BEHAVIORS = tuple(WEIGHTS)


def weight(column="behavior"):
    return F.create_map(*[F.lit(value) for pair in WEIGHTS.items() for value in pair])[F.col(column)]


def write_table(frame, target, partitions=()):
    writer = frame.write.mode("errorifexists")
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.parquet(target)


def clean(spark, args):
    rows = spark.read.text(args.input).select(
        F.regexp_replace("value", "^\ufeff", "").alias("raw")
    ).withColumn("fields", F.split("raw", ",", -1))
    rows = rows.where(~F.lower(F.trim(F.element_at("fields", 1))).eqNullSafe(F.lit("user_id")))
    parsed = rows.select(
        F.size("fields").alias("columns"),
        F.expr("try_cast(trim(get(fields, 0)) as bigint)").alias("user_id"),
        F.expr("try_cast(trim(get(fields, 1)) as bigint)").alias("item_id"),
        F.expr("try_cast(trim(get(fields, 2)) as bigint)").alias("category_id"),
        F.expr("trim(get(fields, 3))").alias("behavior"),
        F.expr("try_cast(trim(get(fields, 4)) as bigint)").alias("event_ts"),
    )
    valid_ids = F.lit(True)
    for name in ("user_id", "item_id", "category_id"):
        valid_ids = valid_ids & F.col(name).isNotNull() & (F.col(name) >= 0)
    reason = (
        F.when(F.col("columns") != 5, "column_count")
        .when(~valid_ids, "invalid_id")
        .when(F.col("behavior").isNull() | ~F.col("behavior").isin(*BEHAVIORS), "invalid_behavior")
        .when(
            F.col("event_ts").isNull() | ~F.col("event_ts").between(args.start, args.end - 1),
            "event_time_out_of_range",
        )
        .otherwise("valid")
    )
    parsed = parsed.withColumn("status", reason).persist(StorageLevel.DISK_ONLY)
    try:
        counts = {row.status: row["count"] for row in parsed.groupBy("status").count().collect()}
        if not counts.get("valid"):
            raise ValueError(f"No valid behavior events: {counts}")
        events = (
            parsed.where(F.col("status") == "valid")
            .select("user_id", "item_id", "category_id", "behavior", "event_ts")
            .withColumn("event_date", F.to_date(F.from_unixtime("event_ts")))
        )
        write_table(events, args.output + "/events", ("event_date",))
        spark.createDataFrame(
            [(args.data_version, args.sha256, args.start, args.end, sum(counts.values()),
              counts["valid"], sum(counts.values()) - counts["valid"], counts)],
            "data_version string, sha256 string, from_ts long, until_ts long, raw_rows long, "
            "valid_rows long, rejected_rows long, counts map<string,long>",
        ).coalesce(1).write.mode("errorifexists").json(args.output + "/quality")
        print(f"{args.data_version} {counts}", flush=True)
    finally:
        parsed.unpersist()


def with_sessions(events):
    seconds = events.select("user_id", "event_ts").distinct()
    chronological = Window.partitionBy("user_id").orderBy("event_ts")
    previous = F.lag("event_ts").over(chronological)
    seconds = seconds.withColumn(
        "start_ts", F.when(previous.isNull() | (F.col("event_ts") - previous >= SESSION_GAP), F.col("event_ts"))
    ).withColumn(
        "session_id", F.last("start_ts", ignorenulls=True).over(
            chronological.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
    ).drop("start_ts")
    return events.join(seconds, ["user_id", "event_ts"])


def behavior_counts(events, period):
    expressions = [
        F.sum(F.when(F.col("behavior") == action, 1).otherwise(0)).alias(action)
        for action in BEHAVIORS
    ]
    return (
        events.withColumn("period_start", F.date_trunc(period, F.to_timestamp(F.from_unixtime("event_ts"))))
        .groupBy("period_start")
        .agg(*expressions,
             F.countDistinct("user_id").alias("active_users"),
             F.countDistinct(F.when(F.col("behavior") == "pv", F.col("user_id"))).alias("uv"),
             F.countDistinct(F.when(F.col("event_ts") == F.col("session_id"),
                                    F.struct("user_id", "session_id"))).alias("sessions"))
        .withColumn("granularity", F.lit(period))
    )


def conversion_groups(events, sessions, start, end):
    complete = sessions.where(
        (F.col("session_id") >= start + SESSION_GAP)
        & (F.col("session_end") <= end - SESSION_GAP)
    ).select("user_id", "session_id")
    groups = ["user_id", "session_id", "item_id"]
    partition = Window.partitionBy(*groups)
    paths = (
        events.join(complete, ["user_id", "session_id"])
        .withColumn(
            "first_pv",
            F.min(F.when(F.col("behavior") == "pv", F.struct("event_ts", "category_id"))).over(partition),
        )
        .where(F.col("first_pv").isNotNull())
        .groupBy(*groups)
        .agg(
            F.first("first_pv").alias("pv"),
            F.min(F.when((F.col("behavior") == "cart") & (F.col("event_ts") > F.col("first_pv.event_ts")),
                         F.col("event_ts"))).alias("cart_ts"),
            F.min(F.when((F.col("behavior") == "fav") & (F.col("event_ts") > F.col("first_pv.event_ts")),
                         F.col("event_ts"))).alias("fav_ts"),
            F.max(F.when(F.col("behavior") == "buy", F.col("event_ts"))).alias("buy_ts"),
        )
        .withColumn("date", F.to_date(F.from_unixtime("session_id")))
        .withColumn("category_id", F.col("pv.category_id"))
        .withColumn("bought", F.coalesce(F.col("buy_ts") > F.col("pv.event_ts"), F.lit(False)))
        .withColumn("cart_bought", F.coalesce(F.col("buy_ts") > F.col("cart_ts"), F.lit(False)))
    )
    return paths


def conversion_summary(paths, dimensions):
    return paths.groupBy(*dimensions).agg(
        F.count("*").alias("clicked_groups"),
        F.count("cart_ts").alias("clicked_then_cart_groups"),
        F.count("fav_ts").alias("clicked_then_fav_groups"),
        F.sum(F.col("bought").cast("long")).alias("clicked_then_bought_groups"),
        F.sum(F.col("cart_bought").cast("long")).alias("clicked_cart_bought_groups"),
    ).withColumn("cvr", F.col("clicked_then_bought_groups") / F.col("clicked_groups"))


def analyze(spark, args):
    events = with_sessions(spark.read.parquet(args.events)).persist(StorageLevel.DISK_ONLY)
    out = args.output
    sessions = events.groupBy("user_id", "session_id").agg(
        F.max("event_ts").alias("session_end"),
        F.count("*").alias("actions"),
        F.countDistinct("item_id").alias("items"),
    ).withColumn("session_date", F.to_date(F.from_unixtime("session_id"))).persist(StorageLevel.DISK_ONLY)
    try:
        write_table(events, out + "/session_events", ("event_date",))
        write_table(sessions, out + "/sessions", ("session_date",))
        write_table(behavior_counts(events, "day").unionByName(behavior_counts(events, "hour")), out + "/behavior")
        depth = sessions.withColumn("duration_seconds", F.col("session_end") - F.col("session_id"))
        write_table(depth.groupBy("session_date").agg(
            *[F.percentile_approx(name, [0.5, 0.90]).alias(name) for name in ("actions", "items", "duration_seconds")]
        ), out + "/session_depth")
        paths = conversion_groups(events, sessions, args.start, args.end).persist(StorageLevel.DISK_ONLY)
        try:
            total = conversion_summary(paths, ["date"]).withColumn("category_id", F.lit(None).cast("long"))
            category = conversion_summary(paths, ["date", "category_id"])
            write_table(total.unionByName(category), out + "/conversion")
        finally:
            paths.unpersist()
        recent = events.where((F.col("event_ts") >= args.end - 7 * 86400) & (F.col("event_ts") < args.end))
        segments = recent.groupBy("user_id").agg(
            F.countDistinct("event_date").alias("active_days"),
            F.max("event_ts").alias("last_active"),
            F.max(weight()).alias("strongest"),
        ).withColumn(
            "segment",
            F.when(F.col("strongest") == 5, "buyer").when(F.col("strongest") >= 2, "interested").otherwise("browser"),
        ).drop("strongest")
        write_table(segments, out + "/segments")
        observed = events.select("user_id", "event_date").distinct()
        cohorts = observed.groupBy("user_id").agg(F.min("event_date").alias("cohort_date"))
        returned = observed.join(cohorts, "user_id").withColumn("offset", F.datediff("event_date", "cohort_date"))
        returns = cohorts.groupBy("cohort_date").count().withColumnRenamed("count", "cohort_users")
        report = []
        last_day = F.to_date(F.from_unixtime(F.lit(args.end - 1)))
        for day in (1, 3):
            hits = returned.where(F.col("offset") == day).groupBy("cohort_date").count().withColumnRenamed("count", "returned")
            report.append(returns.where(F.date_add("cohort_date", day) <= last_day)
                          .join(hits, "cohort_date", "left").fillna(0, subset=["returned"])
                          .withColumn("days_after", F.lit(day))
                          .withColumn("return_rate", F.col("returned") / F.col("cohort_users")))
        write_table(report[0].unionByName(report[1]), out + "/retention")
        hot = events.groupBy("event_date", "item_id").agg(
            F.sum(weight()).alias("weighted_events"),
            F.sum((F.col("behavior") == "pv").cast("long")).alias("clicks"),
        )
        rank = Window.partitionBy("event_date").orderBy(F.desc("weighted_events"), "item_id")
        write_table(hot.withColumn("rank", F.row_number().over(rank)).where(F.col("rank") <= 100),
                    out + "/daily_hot", ("event_date",))
    finally:
        sessions.unpersist()
        events.unpersist()


def export_table(spark, args):
    frame = spark.read.parquet(args.input)
    if args.replay:
        if args.start is None or args.end is None or args.start >= args.end:
            raise ValueError("Replay export requires --start and --end")
        frame = (
            frame.where(F.col("event_ts").between(args.start, args.end - 1))
            .select("event_ts", "user_id", "item_id", "category_id", "behavior")
            .orderBy("event_ts", "user_id", "item_id", "behavior", "category_id")
        )
    if args.sample_users:
        frame = frame.where(F.col("user_id").isin(args.sample_users))
    if args.limit is not None:
        frame = frame.limit(args.limit)
    frame.coalesce(1).write.mode("errorifexists").option("header", True).format(args.format).save(args.output)
