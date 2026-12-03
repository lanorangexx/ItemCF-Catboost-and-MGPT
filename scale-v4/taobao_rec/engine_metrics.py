"""Measure replay latency, throughput, recovery, and final output equality."""
import argparse
import bisect
import csv
import json
import math
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from taobao_rec.store import Store, config, identifier, json_text, now_ms


def rest(settings, path):
    with urlopen(settings["flink"] + path, timeout=3) as response:
        return json.load(response)


def quantile(samples, percentile):
    if not samples:
        return None
    ordered = sorted(samples)
    return ordered[max(0, math.ceil(len(ordered) * percentile) - 1)]


def summarize(db, args):
    run = db.run(identifier(args.run))
    commits = db.query("""
        SELECT user_id,partition_id,offset_num,committed_ms
        FROM rec_commits WHERE run_id=%s ORDER BY user_id,partition_id,offset_num
    """, (args.run,))
    index = defaultdict(list)
    for row in commits:
        index[(row["user_id"], row["partition_id"])].append((row["offset_num"], row["committed_ms"]))
    samples = []
    with Path(args.receipts).open(encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            if row["kind"] != "behavior":
                continue
            key = (int(row["user_id"]), int(row["partition"]))
            offsets = index[key]
            target = bisect.bisect_left(offsets, (int(row["offset"]), -1))
            latency = offsets[target][1] - int(row["sent_ms"]) if target < len(offsets) else None
            if latency is not None and latency < 0:
                raise ValueError(f"Negative latency. Verify worker clock synchronization for {key}")
            samples.append({**row, "run": args.run, "rate": run["rate"], "latency_ms": latency})
    if samples:
        with Path(args.output).open("x", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=samples[0].keys())
            writer.writeheader()
            writer.writerows(samples)
    completed = [row["latency_ms"] for row in samples if row["latency_ms"] is not None]
    outstanding = len(samples) - len(completed)
    timed_out = outstanding + sum(value > args.timeout_ms for value in completed)
    print(json_text({
        "run": args.run, "sent": len(samples), "completed": len(completed), "missing": outstanding,
        "timeout_ms": args.timeout_ms, "timeout_rate": timed_out / len(samples) if samples else None,
        "p50_ms": quantile(completed, 0.5), "p95_ms": quantile(completed, 0.95),
        "p99_ms": quantile(completed, 0.99) if len(completed) >= 100 else None,
    }))


def sample_throughput(settings, args):
    with Path(args.output).open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("time_ms", "state", "source_out", "pending_records"))
        for _ in range(args.duration):
            try:
                job = rest(settings, f"/jobs/{args.job_id}")
                pending = 0
                output = 0
                observed = False
                for vertex in job["vertices"]:
                    if "Source" not in vertex["name"]:
                        continue
                    prefix = f"/jobs/{args.job_id}/vertices/{vertex['id']}/subtasks/metrics"
                    catalog = rest(settings, prefix)
                    names = [row["id"] for row in catalog
                             if row["id"] == "numRecordsOut" or row["id"].endswith("pendingRecords")]
                    if names:
                        query = urlencode({"get": ",".join(names), "agg": "sum"})
                        for row in rest(settings, prefix + "?" + query):
                            if row["id"].endswith("pendingRecords"):
                                pending += int(float(row["sum"]))
                                observed = True
                            else:
                                output += int(float(row["sum"]))
                writer.writerow((now_ms(), job["state"], output, pending if observed else ""))
            except (URLError, TimeoutError, KeyError, ValueError):
                writer.writerow((now_ms(), "unavailable", "", ""))
            stream.flush()
            time.sleep(1)


def compare(db, args):
    def recs(run):
        rows = db.query("SELECT user_id,payload FROM user_rec_snapshot WHERE run_id=%s", (identifier(run),))
        values = {}
        for row in rows:
            payload = json.loads(row["payload"])
            values[row["user_id"]] = {
                key: payload[key] for key in ("logical_ts", "partition", "offset", "short_prefs", "seeds", "top")
            }
        return values

    def hot(run):
        return {row["window_end"]: json.loads(row["payload"]) for row in db.query(
            "SELECT window_end,payload FROM item_hot_snapshot WHERE run_id=%s", (run,)
        )}

    report = {}
    for label, load in (("recommendations", recs), ("hot_windows", hot)):
        first, second = load(args.healthy), load(args.fault)
        report[label] = {
            "healthy": len(first), "fault": len(second),
            "missing": sorted(first.keys() - second.keys()), "additional": sorted(second.keys() - first.keys()),
            "content_differences": sorted(key for key in first.keys() & second.keys() if first[key] != second[key]),
        }
    print(json_text(report))


def inject(settings, db, args):
    deadline = time.monotonic() + args.wait
    latest = None
    while time.monotonic() < deadline:
        job_status = rest(settings, f"/jobs/{args.job_id}")
        checkpoints = rest(settings, f"/jobs/{args.job_id}/checkpoints")
        latest = checkpoints["latest"].get("completed")
        if job_status["state"] == "RUNNING" and latest:
            break
        time.sleep(1)
    else:
        raise RuntimeError("No completed checkpoint before fault injection")
    root = Path(__file__).resolve().parent.parent
    script = root / "ops" / "taskmanager.sh"
    marks = {"stop_requested_ms": now_ms(), "checkpoint_id": latest["id"]}
    subprocess.run(["bash", str(script), "stop"], check=True)
    try:
        time.sleep(args.downtime)
    finally:
        marks["restart_requested_ms"] = now_ms()
        subprocess.run(["bash", str(script), "start"], check=True)
    deadline = time.monotonic() + args.wait
    while time.monotonic() < deadline:
        try:
            checkpoints = rest(settings, f"/jobs/{args.job_id}/checkpoints")
            job_status = rest(settings, f"/jobs/{args.job_id}")
            restored = checkpoints["latest"].get("restored")
            rows = db.query("SELECT MIN(committed_ms) AS first FROM rec_commits WHERE run_id=%s AND committed_ms>%s",
                            (args.run, marks["restart_requested_ms"]))
            first = rows[0]["first"]
            if job_status["state"] == "RUNNING" and restored:
                marks["running_ms"] = marks.get("running_ms", now_ms())
                marks["restored_checkpoint"] = restored["id"]
                if first is not None:
                    marks["first_valid_output_ms"] = first
                    break
        except URLError:
            pass
        time.sleep(1)
    print(json_text(marks))
    Path(args.output).write_text(json_text(marks) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    jobs = parser.add_subparsers(dest="job", required=True)
    latency = jobs.add_parser("latency")
    latency.add_argument("--run", required=True)
    latency.add_argument("--receipts", required=True)
    latency.add_argument("--output", required=True)
    latency.add_argument("--timeout-ms", type=int, default=3000)
    throughput = jobs.add_parser("throughput")
    throughput.add_argument("--job-id", required=True)
    throughput.add_argument("--duration", type=int, default=120)
    throughput.add_argument("--output", required=True)
    check = jobs.add_parser("compare")
    check.add_argument("--healthy", required=True)
    check.add_argument("--fault", required=True)
    fault = jobs.add_parser("fault")
    fault.add_argument("--job-id", required=True)
    fault.add_argument("--run", required=True)
    fault.add_argument("--downtime", type=int, default=10)
    fault.add_argument("--wait", type=int, default=90)
    fault.add_argument("--output", required=True)
    args = parser.parse_args()
    settings = config()
    if args.job == "throughput":
        sample_throughput(settings, args)
        return
    db = Store(settings)
    try:
        if args.job == "latency":
            summarize(db, args)
        elif args.job == "compare":
            compare(db, args)
        else:
            inject(settings, db, args)
    finally:
        db.close()


if __name__ == "__main__":
    main()
