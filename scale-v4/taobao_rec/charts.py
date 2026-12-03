"""Build reproducible charts from exported measurements."""
import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter

NAMES = {
    "standard_itemcf": "ItemCF",
    "als": "Implicit ALS",
    "full": "Full method",
}
COLORS = {"ItemCF": "#4b6fa9", "Implicit ALS": "#dd7a47", "Full method": "#168276"}


def lines(file):
    with Path(file).open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def save_csv(rows, file):
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with file.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def cvr(file, directory):
    rows = sorted((row for row in lines(file) if row.get("category_id") in (None, -1)), key=lambda row: row["date"])
    if not rows:
        raise ValueError("Report lacks all-category conversion rows")
    save_csv(rows, directory / "behavior-cvr.csv")
    dates = [row["date"][5:] for row in rows]
    sample_sizes = [row["clicked_groups"] for row in rows]
    buyers = [row["clicked_then_bought_groups"] for row in rows]
    rates = [x / y for x, y in zip(buyers, sample_sizes)]
    fig, (ax, stages) = plt.subplots(2, 1, figsize=(9, 7), constrained_layout=True)
    ax.plot(dates, rates, "o-", linewidth=2, color="#168276")
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.set_title("Historical detail-view to purchase CVR", loc="left", fontweight="bold")
    ax.set_ylabel("CVR")
    ax.grid(axis="y", alpha=0.25)
    ax.set_ylim(bottom=0)
    for index, (rate, n) in enumerate(zip(rates, sample_sizes)):
        ax.annotate(f"n={n:,}", (index, rate), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=8)
    labels = ["Viewed", "Viewed then cart", "Viewed then cart then bought"]
    values = [sum(sample_sizes), sum(row["clicked_then_cart_groups"] for row in rows),
              sum(row["clicked_cart_bought_groups"] for row in rows)]
    stages.barh(labels[::-1], values[::-1], color=["#168276", "#5799a2", "#9cb8cd"])
    stages.bar_label(stages.containers[0], labels=[f"{n:,}" for n in values[::-1]], padding=6)
    stages.set_xlim(0, max(values) * 1.25)
    stages.set_xlabel("Distinct user–session–item groups")
    fig.savefig(directory / "behavior-cvr.png", dpi=160)
    plt.close(fig)


def metrics(file, directory):
    rows = lines(file)
    kinds = ("standard_itemcf", "als", "full")
    if not rows:
        raise ValueError("No evaluation results")
    save_csv(rows, directory / "algorithm-quality.csv")
    fields = (("ndcg", "NDCG@10"), ("recall", "Recall@10"), ("hit_rate", "HitRate@10"))
    fig, axes = plt.subplots(2, 3, figsize=(12, 6), constrained_layout=True)
    for i, window in enumerate((7200, 1800)):
        indexed = {r["algorithm"]: r for r in rows if r["window_seconds"] == window}
        for j, (field, label) in enumerate(fields):
            ax = axes[i, j]
            labels, values = [], []
            for kind in kinds:
                row = indexed.get(kind, {})
                if row.get(field) is not None:
                    labels.append(NAMES[kind])
                    values.append(row[field])
            ax.bar(labels, values, color=[COLORS[name] for name in labels])
            ax.bar_label(ax.containers[0], labels=[f"{value:.3f}" for value in values], padding=4)
            ax.set_ylim(0, max(values, default=0) * 1.25 + 0.02)
            counts = {r["valid_queries"] for r in indexed.values()}
            n = f" | n={next(iter(counts)):,}" if len(counts) == 1 else ""
            ax.set_title(f"{label} | {window // 60} min{n}", loc="left", fontsize=10)
            ax.grid(axis="y", alpha=0.25)
    fig.savefig(directory / "algorithm-quality.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(9, 4), constrained_layout=True)
    main = {row["algorithm"]: row for row in rows if row["window_seconds"] == 7200}
    for ax, key, label in zip(
        axes, ("long_tail_candidate_recall", "long_tail_recall"), ("Long-tail candidate recall", "Long-tail Recall@10")
    ):
        labels = [NAMES[k] for k in kinds if k in main and main[k].get(key) is not None]
        vals = [main[k][key] for k in kinds if k in main and main[k].get(key) is not None]
        bars = ax.bar(labels, vals, color=[COLORS[n] for n in labels])
        ax.bar_label(bars, labels=[f"{value:.3f}" for value in vals], padding=4)
        ax.set_ylim(0, max(vals, default=0) * 1.28 + 0.02)
        ax.set_title(label, loc="left", fontsize=10)
        ax.set_ylabel("Share of all purchased labels")
    fig.savefig(directory / "algorithm-long-tail.png", dpi=160)
    plt.close(fig)


def latency(file, directory):
    with Path(file).open(encoding="utf-8") as stream:
        groups = {}
        for row in csv.DictReader(stream):
            if row["latency_ms"]:
                groups.setdefault(row["rate"], []).append(float(row["latency_ms"]))
    if not groups:
        raise ValueError("No completed latency samples")
    fig, ax = plt.subplots(figsize=(8, 4), constrained_layout=True)
    for rate, series in sorted(groups.items()):
        series.sort()
        ax.step(series, [(i + 1) / len(series) for i in range(len(series))], where="post",
                label=f"{rate} events/s (n={len(series)})")
    ax.set_xlabel("End-to-end latency (ms)")
    ax.set_ylabel("Cumulative proportion")
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.legend()
    ax.grid(alpha=0.25)
    fig.savefig(directory / "recommendation-latency.png", dpi=160)
    plt.close(fig)


def throughput(file, directory):
    with Path(file).open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) < 2:
        raise ValueError("Throughput needs at least two observations")
    origin = int(rows[0]["time_ms"])
    moments = [(int(row["time_ms"]) - origin) / 1000 for row in rows]
    rates = [float("nan")]
    lag = [float(row["pending_records"]) if row["pending_records"] else float("nan") for row in rows]
    for previous, current in zip(rows, rows[1:]):
        try:
            delta = int(current["source_out"]) - int(previous["source_out"])
            elapsed = (int(current["time_ms"]) - int(previous["time_ms"])) / 1000
            rates.append(delta / elapsed if delta >= 0 and elapsed > 0 else float("nan"))
        except ValueError:
            rates.append(float("nan"))
    fig, (speed, backlog) = plt.subplots(2, 1, figsize=(9, 5), sharex=True, constrained_layout=True)
    speed.plot(moments, rates, color="#168276")
    speed.set_ylabel("Source records/s")
    speed.set_title("Flink source throughput and Kafka backlog", loc="left", fontweight="bold")
    backlog.plot(moments, lag, color="#dd7a47")
    backlog.set_ylabel("Pending records")
    backlog.set_xlabel("Seconds since sampler start")
    for axis in (speed, backlog):
        axis.grid(alpha=0.25)
    fig.savefig(directory / "replay-throughput.png", dpi=160)
    plt.close(fig)


def recovery(file, directory):
    values = json.loads(Path(file).read_text(encoding="utf-8"))
    origin = values["stop_requested_ms"]
    keys = ("stop_requested_ms", "restart_requested_ms", "running_ms", "first_valid_output_ms")
    labels = ("Stop requested", "Restart requested", "Job RUNNING", "First committed recommendation")
    moments = [(values[key] - origin) / 1000 for key in keys]
    fig, axis = plt.subplots(figsize=(9, 3.7), constrained_layout=True)
    axis.hlines(0, 0, moments[-1], color="#a9b8c6", linewidth=2)
    for i, (time, label) in enumerate(zip(moments, labels)):
        height = (0.50, -0.55, 0.70, -0.92)[i]
        axis.plot(time, 0, "o", color="#168276")
        axis.annotate(f"{label}\n{time:.2f} s", xy=(time, 0), xytext=(time, height),
                      ha="center", va="center", fontsize=9,
                      arrowprops={"arrowstyle": "-", "color": "#8a9aac"})
    axis.set_ylim(-1.25, 1.15)
    axis.set_yticks([])
    axis.set_xlim(-3, max(moments[-1] + 4, 5))
    axis.set_xlabel("Seconds since TaskManager stop request")
    axis.set_title(f"Recovery from HDFS checkpoint {values['restored_checkpoint']}", loc="left", fontweight="bold")
    axis.spines[["left", "right", "top"]].set_visible(False)
    fig.savefig(directory / "taskmanager-recovery.png", dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    jobs = {"cvr": cvr, "metrics": metrics, "latency": latency, "throughput": throughput, "recovery": recovery}
    parser.add_argument("kind", choices=jobs)
    parser.add_argument("file")
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    jobs[args.kind](args.file, args.directory)


if __name__ == "__main__":
    main()
