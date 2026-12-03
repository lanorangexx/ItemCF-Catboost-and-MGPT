"""Commit scored recommendations without blocking the keyed scoring operator."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import threading
import time
from weakref import WeakValueDictionary

from pyflink.datastream.functions import AsyncFunction

from taobao_rec.store import Store, json_text, now_ms


class RecommendationWriter(AsyncFunction):
    def __init__(self, settings, run_id, concurrency, trace_dir=None, write_mode="call"):
        self.settings = settings
        self.run_id = run_id
        self.concurrency = concurrency
        self.trace_dir = trace_dir
        self.write_mode = write_mode

    def open(self, runtime_context):
        self.subtask = runtime_context.get_index_of_this_subtask()
        self.user_locks = WeakValueDictionary()
        self.connection = threading.local()
        self.stores = []
        self.executor = ThreadPoolExecutor(max_workers=self.concurrency, thread_name_prefix="rec-mysql")
        self.trace_fd = None
        if self.trace_dir:
            path = Path(self.trace_dir) / (self.run_id + ".jsonl")
            self.trace_fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o640)

    def close(self):
        self.executor.shutdown(wait=True, cancel_futures=True)
        try:
            for store in self.stores:
                store.close()
        finally:
            if self.trace_fd is not None:
                os.close(self.trace_fd)

    async def async_invoke(self, value):
        received_ms = now_ms()
        event, snapshot, trace = value
        user = event["user_id"]
        lock = self.user_locks.get(user)
        if lock is None:
            lock = asyncio.Lock()
            self.user_locks[user] = lock
        async with lock:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(self.executor, self.write, event, snapshot, trace, received_ms)
        return [("recommendation", user, event["offset_num"])]

    def write(self, event, snapshot, trace, received_ms):
        started_ms = now_ms()
        started = time.perf_counter_ns()
        store = getattr(self.connection, "store", None)
        if store is None:
            store = Store(self.settings)
            self.connection.store = store
            self.stores.append(store)
        if event["kind"] == "query":
            store.store_eval_snapshot(self.run_id, event, snapshot)
        elif self.write_mode == "call":
            store.commit_recommendation(self.run_id, event, snapshot)
        else:
            store.store_recommendations(self.run_id, event, snapshot)
        finished = time.perf_counter_ns()
        confirmed_ms = now_ms()
        if self.trace_fd is not None and trace is not None:
            row = {**trace, "writer_subtask": self.subtask, "writer_received_ms": received_ms,
                   "write_started_ms": started_ms, "confirmed_ms": confirmed_ms,
                   "write_confirm_ms": (finished - started) / 1e6}
            os.write(self.trace_fd, (json_text(row) + "\n").encode("utf-8"))
