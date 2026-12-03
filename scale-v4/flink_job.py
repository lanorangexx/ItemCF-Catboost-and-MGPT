"""Flink event-time trends and keyed real-time recommendations."""
import argparse
import heapq
import json
import time
from pathlib import Path

from pyflink.common import Configuration, Time, Types
from pyflink.datastream import AsyncDataStream, CheckpointingMode, DataStream, StreamExecutionEnvironment
from pyflink.datastream.data_stream import KeyedStream
from pyflink.datastream.functions import KeyedBroadcastProcessFunction, KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor
from pyflink.java_gateway import get_gateway
from pyflink.table import StreamTableEnvironment

from taobao_rec.index import LocalModelIndex, query_model
from taobao_rec.recommender import INTENT, WEIGHTS, window_heat
from taobao_rec.replay import topic_for
from taobao_rec.store import Store, config, identifier, json_text, now_ms
from taobao_rec.writer import RecommendationWriter

OBJ = Types.PICKLED_BYTE_ARRAY()
MINUTE = 60
BEHAVIORS = list(WEIGHTS)
EVENT_FIELDS = ("kind", "user_id", "item_id", "category_id", "behavior", "event_ts", "sent_ms",
                "partition_id", "offset_num", "ingress_ms", "routed_ms")


class Recommendations(KeyedBroadcastProcessFunction):
    def __init__(self, run, model, preload, hot_state, index_file, trace, quality=False):
        self.run, self.model = run, model
        self.preload = preload
        self.hot_state = hot_state
        self.index_file = index_file
        self.trace = trace
        self.quality = quality

    def open(self, runtime_context):
        self.index = LocalModelIndex(self.index_file, self.model["version"])
        self.subtask = runtime_context.get_index_of_this_subtask()
        self.actions = runtime_context.get_map_state(MapStateDescriptor("actions-24h", Types.STRING(), Types.PICKLED_BYTE_ARRAY()))
        self.clock = runtime_context.get_state(ValueStateDescriptor("logical-clock", Types.LONG()))
        self.timeline = runtime_context.get_state(ValueStateDescriptor("recent-actions", Types.PICKLED_BYTE_ARRAY()))
        self.initialized = runtime_context.get_state(ValueStateDescriptor("preloaded", Types.BOOLEAN()))
        self.late = runtime_context.get_metrics_group().counter("late_user_events")
        self.scorer = None
        self.ranker_unavailable = False
        if self.model.get("ranker_file"):
            try:
                from catboost import CatBoostRanker

                ranker = CatBoostRanker()
                ranker.load_model(self.model["ranker_file"])
                self.scorer = lambda rows: ranker.predict(rows, thread_count=1)
            except (ImportError, OSError, ValueError, RuntimeError):
                self.ranker_unavailable = True

    def close(self):
        self.index.close()

    def process_element(self, probe, ctx):
        entered_ms = now_ms()
        entered = time.perf_counter_ns()
        event = dict(zip(EVENT_FIELDS, probe))
        ts = event["event_ts"]
        clock = self.clock.value()
        if clock is None:
            clock = ts
        if ts < clock - 10:
            self.late.inc()
        now = max(clock, ts)
        self.clock.update(now)
        if not self.initialized.value():
            for item, category, action, stamp in self.preload.get(event["user_id"], []):
                self.actions.put(f"{item}:{action}", (item, category, action, stamp))
            self.initialized.update(True)
        if event["kind"] == "query":
            if clock > ts:
                raise ValueError("An evaluation query arrived after a later behavior for the same user")
            yield self.publish(event, ts, ctx, entered_ms, entered)
            return
        if event["kind"] == "behavior" and ts >= now - INTENT:
            action = event["behavior"]
            key = f"{event['item_id']}:{action}"
            old = self.actions.get(key)
            record = (event["item_id"], event["category_id"], action, ts)
            if old is None or (ts, -record[1]) > (old[3], -old[1]):
                self.actions.put(key, record)
            timeline = list(self.timeline.value() or [])
            timeline.append(record)
            timeline.sort(key=lambda row: (-row[3], row[0], row[2]))
            self.timeline.update(timeline[:20])
        if self.quality:
            return
        yield self.publish(event, now, ctx, entered_ms, entered)

    def process_broadcast_element(self, snapshot, ctx):
        end, payload = snapshot
        state = ctx.get_broadcast_state(self.hot_state)
        state.put(end, payload)
        return []

    def publish(self, event, now, ctx, entered_ms, entered):
        values = []
        expired = []
        for key, record in self.actions.items():
            if record[3] >= now - INTENT:
                values.append(record)
            else:
                expired.append(key)
        for key in expired:
            self.actions.remove(key)

        model = self.model
        run_id = self.run["run_id"]
        state_ready = time.perf_counter_ns()
        heat = ctx.get_broadcast_state(self.hot_state)
        hot_end = max((end for end in heat.keys() if end <= now - 10), default=None)
        hot_items = json.loads(heat.get(hot_end)) if hot_end is not None else []
        trending = [(row["item_id"], row["category_id"], row["score"]) for row in hot_items]
        hot_ready = time.perf_counter_ns()
        index_ns = rank_ns = 0

        def fetch(kind, ids):
            nonlocal index_ns
            start = time.perf_counter_ns()
            docs = self.index.fetch(kind, ids)
            index_ns += time.perf_counter_ns() - start
            return docs

        def score(rows):
            nonlocal rank_ns
            start = time.perf_counter_ns()
            scores = self.scorer(rows)
            rank_ns += time.perf_counter_ns() - start
            return scores

        state, ranking, _, _ = query_model(
            fetch, event["user_id"], values, now, trending, model["penalty"], model["use_low_rank"],
            score if self.scorer else None, include_baseline=False,
        )
        ranked = time.perf_counter_ns()
        snapshot = {
            "run_id": run_id, "user_id": event["user_id"], "logical_ts": now,
            "trigger": event.get("behavior", event["kind"]),
            "model_version": model["version"], "model_cutoff": model["cutoff"],
            "partition": event["partition_id"], "offset": event["offset_num"],
            "hot_window_end": hot_end, "long_prefs": state["long_prefs"],
            "short_prefs": state["short_prefs"], "seeds": state["seeds"], "intents": state["intent"],
            "actions": self.timeline.value() or [], "top": ranking["top"],
            "fallback": "ranker_unavailable" if self.ranker_unavailable else
                        ("offline_hot" if hot_end is None else None),
        }
        trace = None
        if self.trace:
            trace = {"kind": event["kind"], "user_id": event["user_id"], "partition": event["partition_id"],
                     "offset": event["offset_num"], "event_ts": event["event_ts"], "ingress_ms": event["ingress_ms"],
                     "routed_ms": event["routed_ms"],
                     "entered_ms": entered_ms, "compute_ready_ms": now_ms(), "timer_ms": 0,
                     "recommendation_subtask": self.subtask,
                     "user_state_ms": (state_ready - entered) / 1e6, "hot_ms": (hot_ready - state_ready) / 1e6,
                     "index_ms": index_ns / 1e6, "catboost_ms": rank_ns / 1e6,
                     "candidate_ms": (ranked - hot_ready - index_ns - rank_ns) / 1e6,
                     "hot_window_end": hot_end, "ranker_unavailable": self.ranker_unavailable}
        return event, snapshot, trace


class TopHeat(KeyedProcessFunction):
    def __init__(self, settings, run_id):
        self.settings, self.run_id = settings, run_id

    def open(self, runtime_context):
        self.db = Store(self.settings)
        self.heap = runtime_context.get_state(ValueStateDescriptor("top-100", Types.PICKLED_BYTE_ARRAY()))

    def close(self):
        self.db.close()

    def process_element(self, row, ctx):
        end, item = row
        if item is not None:
            heap = self.heap.value() or []
            if len(heap) < 100:
                heapq.heappush(heap, item)
            else:
                heapq.heappushpop(heap, item)
            self.heap.update(heap)
        ctx.timer_service().register_event_time_timer(end * 1000)
        return []

    def on_timer(self, timestamp, ctx):
        end = timestamp // 1000
        values = sorted(self.heap.value() or [], reverse=True)
        self.heap.clear()
        items = [
            {"item_id": -item, "category_id": category, "score": score,
             "counts": dict(zip(BEHAVIORS, counts))}
            for score, item, category, counts in values
        ]
        payload = json_text(items)
        self.db.execute(
            "INSERT INTO item_hot_snapshot VALUES (%s,%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE payload=item_hot_snapshot.payload",
            (self.run_id, end, now_ms(), payload),
        )
        yield end, payload


def heat_candidate(row):
    end, item, category, recent, previous = row
    return end, None if item < 0 else (window_heat(recent, previous), -item, category, tuple(recent))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--checkpoints", required=True)
    parser.add_argument("--preload")
    parser.add_argument("--parallelism", type=int, default=2)
    parser.add_argument("--source-parallelism", type=int)
    parser.add_argument("--heat-parallelism", type=int)
    parser.add_argument("--quality", action="store_true")
    parser.add_argument("--stream-jar", type=Path, required=True)
    parser.add_argument("--index-file", required=True)
    parser.add_argument("--trace-dir")
    parser.add_argument("--bundle-time-ms", type=int, default=50)
    parser.add_argument("--write-concurrency", type=int, default=4)
    parser.add_argument("--write-mode", choices=("call", "statements"), default="call")
    args = parser.parse_args()
    if args.bundle_time_ms < 1 or args.write_concurrency < 1:
        parser.error("Bundle time and MySQL writer concurrency must be positive")
    run_id = identifier(args.run)
    settings = config()
    store = Store(settings)
    try:
        run = store.run(run_id)
        model = store.model(run["model_version"])
    finally:
        store.close()
    settings = {**settings, **settings.get("worker_database", {})}
    preload = {}
    if args.preload:
        with Path(args.preload).open(encoding="utf-8") as source:
            for line in source:
                row = json.loads(line)
                preload.setdefault(row["user_id"], []).append(
                    (row["item_id"], row["category_id"], row["behavior"], row["event_ts"])
                )

    configuration = Configuration()
    configuration.set_string("execution.checkpointing.storage", "filesystem")
    configuration.set_string("execution.checkpointing.dir", args.checkpoints)
    configuration.set_string("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")
    configuration.set_string("restart-strategy.type", "fixed-delay")
    configuration.set_string("restart-strategy.fixed-delay.attempts", "5")
    configuration.set_string("restart-strategy.fixed-delay.delay", "5 s")
    configuration.set_string("python.fn-execution.bundle.size", "200")
    configuration.set_string("python.fn-execution.bundle.time", str(args.bundle_time_ms))
    env = StreamExecutionEnvironment.get_execution_environment(configuration)
    env.set_parallelism(args.parallelism)
    env.enable_checkpointing(30000, CheckpointingMode.EXACTLY_ONCE)
    env.add_jars(args.stream_jar.resolve().as_uri())
    table = StreamTableEnvironment.create(env)
    table.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "15 s")
    table.execute_sql(f"""
        CREATE TEMPORARY TABLE behaviors (
            kind STRING, user_id BIGINT, item_id BIGINT, category_id BIGINT, behavior STRING,
            event_ts BIGINT, sent_ms BIGINT,
            partition_id INT METADATA FROM 'partition' VIRTUAL,
            offset_num BIGINT METADATA FROM 'offset' VIRTUAL,
            rowtime AS TO_TIMESTAMP_LTZ(event_ts * 1000, 3),
            WATERMARK FOR rowtime AS rowtime - INTERVAL '10' SECOND
        ) WITH (
            'connector'='kafka', 'topic'='{topic_for(run_id)}',
            'properties.bootstrap.servers'='{settings.get("kafka_source", settings["kafka"])}',
            'properties.group.id'='flink-{run_id}', 'scan.startup.mode'='earliest-offset',
            'scan.parallelism'='{args.source_parallelism or args.parallelism}',
            'format'='json', 'json.ignore-parse-errors'='true'
        )
    """)
    source = table.to_data_stream(table.from_path("behaviors"))
    java_inputs = get_gateway().jvm.taobao.stream.StreamInputs
    events = java_inputs.validated(source._j_data_stream)
    first = ((run["from_ts"] + 35 * MINUTE + MINUTE - 1) // MINUTE) * MINUTE
    final = (run["until_ts"] // MINUTE) * MINUTE
    heat_rows = DataStream(java_inputs.itemHeat(events, first, final, args.heat_parallelism or args.parallelism))
    hot_state = MapStateDescriptor("published-heat-by-minute", Types.LONG(), Types.STRING())
    published_heat = heat_rows.map(heat_candidate, output_type=OBJ).key_by(
        lambda row: row[0], key_type=Types.LONG()
    ).process(TopHeat(settings, run_id), output_type=OBJ).name("global-top-100").uid("global-top-100")

    observed_users = ",".join(str(user) for user in run["observed"])
    j_probes = java_inputs.recommendations(events, observed_users)
    probe_type = Types.ROW([Types.STRING(), Types.LONG(), Types.LONG(), Types.LONG(), Types.STRING(),
                            Types.LONG(), Types.LONG(), Types.INT(), Types.LONG(), Types.LONG(), Types.LONG()])
    probes = KeyedStream(j_probes, probe_type, DataStream(j_probes))
    scored = probes.connect(
        published_heat.broadcast(hot_state)
    ).process(
        Recommendations(run, model, preload, hot_state, args.index_file, bool(args.trace_dir), args.quality),
        output_type=OBJ
    ).name("personalized-top-ten").uid("personalized-top-ten-v2")
    # Forward one scoring shard to one writer shard so one user keeps a single ordered lane.
    committed = AsyncDataStream.unordered_wait(
        scored.forward(), RecommendationWriter(settings, run_id, args.write_concurrency, args.trace_dir,
                                              args.write_mode),
        timeout=Time.seconds(30), capacity=8 * args.write_concurrency, output_type=OBJ
    )
    committed.name("recommendation-mysql-async-writer").uid("recommendation-mysql-async-writer-v1").print()
    env.execute("taobao-replay-" + run_id)


if __name__ == "__main__":
    main()
