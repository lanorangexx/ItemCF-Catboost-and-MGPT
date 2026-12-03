"""Cloud Spark command entry point."""
import argparse
import re
from datetime import datetime, timezone, timedelta
from pyspark.sql import SparkSession

from taobao_rec import batch, evaluate, index, model

SHANGHAI = timezone(timedelta(hours=8))
START = int(datetime(2017, 11, 25, tzinfo=SHANGHAI).timestamp())
END = int(datetime(2017, 12, 4, tzinfo=SHANGHAI).timestamp())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    jobs = parser.add_subparsers(dest="job", required=True)
    clean = jobs.add_parser("clean")
    clean.add_argument("--input", required=True)
    clean.add_argument("--data-version", required=True)
    clean.add_argument("--sha256", required=True)
    analysis = jobs.add_parser("analyze")
    analysis.add_argument("--events", required=True)
    for job in (clean, analysis):
        job.add_argument("--output", required=True)
        job.add_argument("--start", type=int, default=START)
        job.add_argument("--end", type=int, default=END)
    train = jobs.add_parser("train")
    train.add_argument("--events", required=True)
    train.add_argument("--output", required=True)
    train.add_argument("--cutoff", type=int, required=True)
    train.add_argument("--model-version", required=True)
    train.add_argument("--data-version", required=True)
    for name, default in (("min-users", 20), ("min-common", 3), ("seed-limit", 200000),
                          ("session-limit", 20), ("als-limit", 50000), ("als-rank", 16),
                          ("als-iters", 5), ("als-blocks", 12)):
        train.add_argument("--" + name, type=int, default=default)
    low_rank = jobs.add_parser("low-rank")
    low_rank.add_argument("--model", required=True)
    low_rank.add_argument("--threads", type=int, default=2)
    pack = jobs.add_parser("pack")
    pack.add_argument("--model", required=True)
    pack.add_argument("--local-file", required=True)
    pack.add_argument("--output", required=True)
    pack.add_argument("--without-low-rank", action="store_true")
    metrics = jobs.add_parser("evaluate")
    metrics.add_argument("--ranker")
    metrics.add_argument("--full-only", action="store_true")
    metrics.add_argument("--prepared-cache")
    metrics.add_argument("--local-index", help="Identical read-only index path on the driver and every worker")
    ranker = jobs.add_parser("fit-ranker")
    ranker.add_argument("--local-file", required=True)
    ranker.add_argument("--max-rows", type=int, default=1_000_000)
    ranker.add_argument("--iterations", type=int, default=200)
    ranker.add_argument("--depth", type=int, choices=(4, 6), default=4)
    ranker.add_argument("--threads", type=int, default=2)
    ranker.add_argument("--feature-cache")
    for job in (metrics, ranker):
        job.add_argument("--index", required=True)
        job.add_argument("--model", required=True)
        job.add_argument("--penalty", choices=(0, 10, 20), type=int, default=10)
        job.add_argument("--low-rank", action="store_true")
    window = jobs.add_parser("windows")
    for job in (metrics, ranker, window):
        job.add_argument("--events", required=True)
        job.add_argument("--output", required=True)
        job.add_argument("--users", type=int, default=5000)
        job.add_argument("--start", type=int, required=True)
        job.add_argument("--end", type=int, required=True)
    export = jobs.add_parser("export")
    export.add_argument("--input", required=True)
    export.add_argument("--output", required=True)
    export.add_argument("--format", choices=("json", "csv"), default="json")
    export.add_argument("--replay", action="store_true")
    export.add_argument("--start", type=int)
    export.add_argument("--end", type=int)
    export.add_argument("--limit", type=int)
    export.add_argument("--sample-users", nargs="*", type=int)
    args = parser.parse_args()
    if getattr(args, "start", None) is not None and getattr(args, "end", None) is not None and args.start >= args.end:
        parser.error("--start must precede --end")
    if args.job == "clean" and not re.fullmatch(r"[0-9a-fA-F]{64}", args.sha256):
        parser.error("--sha256 must be a SHA-256 checksum")
    if args.job == "evaluate" and args.prepared_cache and not args.full_only:
        parser.error("--prepared-cache requires --full-only")
    spark = SparkSession.builder.appName("taobao-" + args.job).config(
        "spark.sql.session.timeZone", "Asia/Shanghai"
    ).getOrCreate()
    try:
        {"clean": batch.clean, "analyze": batch.analyze, "train": model.train,
         "low-rank": model.build_low_rank, "pack": index.pack, "evaluate": evaluate.evaluate,
         "fit-ranker": evaluate.fit_ranker, "windows": evaluate.validate_windows,
         "export": batch.export_table}[args.job](spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
