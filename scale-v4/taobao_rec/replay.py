"""Publish project snapshots and replay recorded behavior into Kafka."""
import argparse
import csv
import json
import os
import subprocess
import time
from pathlib import Path

from taobao_rec.recommender import WEIGHTS
from taobao_rec.store import Store, config, identifier, json_text, now_ms

HDFS = "/usr/local/hadoop/bin/hdfs"


def topic_for(run_id):
    return "taobao-rec-" + identifier(run_id)


def create_producer(settings):
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": settings["kafka"], "enable.idempotence": True,
                     "linger.ms": 1, "delivery.timeout.ms": 20000, "acks": "all"})


def send(producer, run, event, callback=None, partition=None, partitions=2):
    event = {**event, "sent_ms": now_ms()}
    key = str(event.get("user_id", 0)).encode()
    # Explicit partition assignment makes Python and API producers use the same key mapping.
    target = int(event["user_id"]) % partitions if partition is None else partition
    while True:
        try:
            producer.produce(topic_for(run), key=key, value=json_text(event).encode(), partition=target,
                             on_delivery=callback)
            break
        except BufferError:
            producer.poll(0.02)
    producer.poll(0)
    return event


def create_run(settings, db, args):
    from confluent_kafka.admin import AdminClient, NewTopic

    model = db.model(args.model)
    if args.start < model["cutoff"] or args.start >= args.end:
        raise ValueError("Replay needs a nonempty interval after the model cutoff")
    if args.mode == "demo" and not args.users:
        raise ValueError("Provide the users for the interactive demo")
    topic = topic_for(args.run)
    admin = AdminClient({"bootstrap.servers": settings["kafka"]})
    admin.create_topics(
        [NewTopic(topic, num_partitions=args.partitions, replication_factor=1)], operation_timeout=10
    )[topic].result(timeout=15)
    db.execute(
        "INSERT INTO replay_run(run_id,model_version,mode,from_ts,until_ts,logical_ts,rate,observed) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
        (args.run, args.model, args.mode, args.start, args.end, args.start, args.rate,
         json_text(sorted(set(args.users)))),
    )
    print(topic)


def topic_partition_count(settings, run_id):
    from confluent_kafka.admin import AdminClient

    topic = topic_for(run_id)
    metadata = AdminClient({"bootstrap.servers": settings["kafka"]}).list_topics(topic=topic, timeout=8)
    result = metadata.topics[topic]
    if result.error or not result.partitions:
        raise RuntimeError(f"Cannot get partitions for {topic}")
    return len(result.partitions)


def read_anchors(path, observed, start, until):
    if not path:
        return []
    with Path(path).open(encoding="utf-8") as source:
        anchors = sorted((int(q["query_ts"]), int(q["user_id"])) for q in map(json.loads, source))
    if len(set(anchors)) != len(anchors) or any(not start <= ts <= until or user not in observed for ts, user in anchors):
        raise ValueError("Invalid evaluation anchors for replay interval or observer set")
    return anchors


def replay(settings, db, run, file, receipts, anchors=None):
    from confluent_kafka import KafkaException

    if run["status"] != "prepared":
        raise ValueError("Create a fresh run_id before starting replay")
    run_id = run["run_id"]
    producer = create_producer(settings)
    observed = set(run["observed"])
    partitions = topic_partition_count(settings, run_id)
    origin = time.monotonic()
    n = 0
    missed = []
    last_ts = run["from_ts"]
    next_marker = (last_ts // 60 + 1) * 60
    until = run["until_ts"]
    queries = iter(read_anchors(anchors, observed, run["from_ts"], until))
    next_query = next(queries, None)
    output = Path(receipts)
    output.parent.mkdir(parents=True, exist_ok=True)
    db.execute("UPDATE replay_run SET status='replaying' WHERE run_id=%s", (run_id,))
    try:
        with Path(file).open(encoding="utf-8") as source, output.open("x", newline="", encoding="utf-8") as receipt:
            writer = csv.writer(receipt)
            writer.writerow(("kind", "user_id", "event_ts", "partition", "offset", "sent_ms"))

            def callback(kind, user, timestamp, sent_at):
                def delivered(error, message):
                    if error is not None:
                        missed.append(str(error))
                    else:
                        writer.writerow((kind, user, timestamp, message.partition(), message.offset(), sent_at))
                return delivered

            def deliver(event, kind, partition=None):
                timestamp = event["event_ts"]
                user = event.get("user_id")
                receipt_callback = callback(kind, user, timestamp, now_ms()) if kind != "behavior" or user in observed else None
                def complete(error, message):
                    if receipt_callback:
                        receipt_callback(error, message)
                    elif error is not None:
                        missed.append(str(error))
                send(producer, run_id, event, complete, partition, partitions)

            def progress_through(timestamp):
                nonlocal next_marker
                while next_marker <= timestamp:
                    for partition in range(partitions):
                        deliver({"kind": "progress", "event_ts": next_marker}, "progress", partition)
                    next_marker += 60

            def queries_through(timestamp):
                nonlocal next_query
                while next_query and next_query[0] <= timestamp:
                    anchor, user = next_query
                    progress_through(anchor)
                    deliver({"kind": "query", "event_ts": anchor, "user_id": user}, "query")
                    next_query = next(queries, None)

            for line in source:
                event = json.loads(line)
                ts = int(event["event_ts"])
                if not run["from_ts"] <= ts < until:
                    continue
                if ts < last_ts:
                    raise ValueError("Replay input is not ordered by event_ts")
                delay = n / run["rate"] - (time.monotonic() - origin)
                if delay > 0:
                    time.sleep(delay)
                queries_through(ts)
                progress_through(ts)
                deliver({**event, "kind": "behavior"}, "behavior")
                n += 1
                last_ts = ts
                if missed:
                    raise KafkaException(missed[0])
            final_marker = until if run["mode"] == "history" else last_ts
            queries_through(final_marker)
            progress_through(final_marker)
            for partition in range(partitions):
                final_clock = max(last_ts + 11, until + 11) if run["mode"] == "history" else last_ts
                deliver({"kind": "progress", "event_ts": final_clock}, "progress", partition)
            outstanding = producer.flush(30)
            if outstanding or missed:
                raise RuntimeError("Kafka delivery incomplete")
        status = "interactive" if run["mode"] == "demo" else "sent"
        db.execute("UPDATE replay_run SET logical_ts=%s,status=%s WHERE run_id=%s", (last_ts, status, run_id))
    except Exception:
        db.execute("UPDATE replay_run SET status='failed' WHERE run_id=%s", (run_id,))
        raise
    print(json_text({"run_id": run_id, "sent_events": n, "seconds": time.monotonic() - origin}))


def import_json(db, table, file, version):
    with Path(file).open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            if table == "conversion":
                db.execute(
                    "INSERT INTO conversion_daily VALUES (%s,%s,%s,%s,%s,%s,%s) AS new "
                    "ON DUPLICATE KEY UPDATE clicked_groups=new.clicked_groups,"
                    "clicked_then_cart_groups=new.clicked_then_cart_groups,"
                    "clicked_then_bought_groups=new.clicked_then_bought_groups,"
                    "clicked_cart_bought_groups=new.clicked_cart_bought_groups",
                    (version, row["date"], row.get("category_id", -1), row["clicked_groups"],
                     row["clicked_then_cart_groups"], row["clicked_then_bought_groups"],
                     row["clicked_cart_bought_groups"]),
                )
            else:
                db.execute(
                    "INSERT INTO rec_eval_metrics VALUES (%s,%s,%s,%s) AS new ON DUPLICATE KEY UPDATE metrics=new.metrics",
                    (version, row["algorithm"], row["window_seconds"], json_text(row)),
                )


def freeze_history(settings, db, run):
    if run["mode"] != "history" or run["status"] != "sent":
        raise ValueError("The history replay must finish sending its full interval")
    ready = (run["until_ts"] // 60) * 60
    cutoff = time.monotonic() + int(os.environ.get("TAOBAO_FREEZE_TIMEOUT_SECONDS", "120"))
    while db.hot(run["run_id"])["window_end"] != ready:
        if time.monotonic() > cutoff:
            raise TimeoutError("Final event-time trend window was not written")
        time.sleep(0.5)
    producer = create_producer(settings)
    partitions = topic_partition_count(settings, run["run_id"])
    pending = {}
    errors = []

    def acknowledge(user):
        def result(error, message):
            if error:
                errors.append(str(error))
            else:
                pending[user] = (message.partition(), message.offset())
        return result

    for user in run["observed"]:
        send(producer, run["run_id"], {"kind": "refresh", "event_ts": run["until_ts"], "user_id": user},
             acknowledge(user), partitions=partitions)
    if producer.flush(20) or errors:
        raise RuntimeError("Final refresh delivery did not complete")
    cutoff = time.monotonic() + 45
    while pending:
        rows = db.query("SELECT user_id,partition_id,offset_num FROM user_rec_snapshot WHERE run_id=%s", (run["run_id"],))
        for row in rows:
            expected = pending.get(row["user_id"])
            if expected and expected[0] == row["partition_id"] and expected[1] <= row["offset_num"]:
                del pending[row["user_id"]]
        if pending and time.monotonic() > cutoff:
            raise TimeoutError(f"Final refresh still pending for {len(pending)} users")
        if pending:
            time.sleep(0.5)
    print(json_text({"run_id": run["run_id"], "event_cutoff": run["until_ts"], "hot_windows_complete": True}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    jobs = parser.add_subparsers(dest="job", required=True)
    publish = jobs.add_parser("publish-model")
    publish.add_argument("--model", required=True)
    publish.add_argument("--index", required=True)
    publish.add_argument("--penalty", choices=(0, 10, 20), default=10, type=int)
    publish.add_argument("--low-rank", action="store_true")
    publish.add_argument("--ranker")
    build = jobs.add_parser("create-run")
    build.add_argument("--run", required=True)
    build.add_argument("--model", required=True)
    build.add_argument("--start", type=int, required=True)
    build.add_argument("--end", type=int, required=True)
    build.add_argument("--mode", choices=("history", "demo"), default="history")
    build.add_argument("--users", type=int, nargs="*", default=[])
    build.add_argument("--rate", type=int, choices=range(1, 100001), default=500, metavar="EVENTS_PER_SEC")
    build.add_argument("--partitions", type=int, choices=range(1, 33), default=2)
    send_events = jobs.add_parser("replay")
    send_events.add_argument("--run", required=True)
    send_events.add_argument("--file", required=True)
    send_events.add_argument("--receipts", required=True)
    send_events.add_argument("--anchors")
    freeze = jobs.add_parser("freeze-history")
    freeze.add_argument("--run", required=True)
    import_metrics = jobs.add_parser("import-report")
    import_metrics.add_argument("--table", choices=("conversion", "evaluation"), required=True)
    import_metrics.add_argument("--file", required=True)
    import_metrics.add_argument("--version", required=True)
    args = parser.parse_args()
    settings = config()
    db = Store(settings)
    try:
        if args.job == "publish-model":
            print(db.publish_model(args.index, args.model, args.penalty, args.low_rank, args.ranker))
        elif args.job == "create-run":
            create_run(settings, db, args)
        elif args.job == "replay":
            replay(settings, db, db.run(identifier(args.run)), args.file, args.receipts, args.anchors)
        elif args.job == "freeze-history":
            freeze_history(settings, db, db.run(identifier(args.run)))
        else:
            import_json(db, args.table, args.file, identifier(args.version))
    finally:
        db.close()


if __name__ == "__main__":
    main()
