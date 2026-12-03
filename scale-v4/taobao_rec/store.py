"""MySQL access for versioned model releases, replay runs, and snapshots."""
import json
import os
import re
import sqlite3
import time
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = ROOT / "etc" / "service.json"
VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")


def identifier(value):
    if not isinstance(value, str) or not VERSION.fullmatch(value):
        raise ValueError("Invalid dataset, model, experiment or run ID")
    return value


def config():
    path = Path(os.environ.get("TAOBAO_CONFIG", str(DEFAULT_CONFIG)))
    return json.loads(path.read_text())


def json_text(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def now_ms():
    return time.time_ns() // 1_000_000


class Store:
    def __init__(self, settings):
        address = ({"host": settings["mysql_host"], "port": int(settings["mysql_port"])}
                   if settings.get("mysql_host") else {"unix_socket": settings["mysql_socket"]})
        self.db = pymysql.connect(
            **address, user=settings.get("mysql_user", "taobao_app"),
            password=settings["mysql_password"], database="taobao_rec",
            charset="utf8mb4", autocommit=True, connect_timeout=3, read_timeout=5, write_timeout=5,
        )

    def close(self):
        self.db.close()

    def query(self, sql, args=()):
        self.db.ping(reconnect=True)
        with self.db.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute(sql, args)
            return list(cursor.fetchall())

    def execute(self, sql, args=()):
        self.db.ping(reconnect=True)
        with self.db.cursor() as cursor:
            return cursor.execute(sql, args)

    def fetch(self, version, kind, ids):
        items = {}
        for start in range(0, len(ids), 500):
            batch = ids[start:start + 500]
            marks = ",".join("%s" for _ in batch)
            rows = self.query(
                f"SELECT record_id,document FROM model_index WHERE version=%s AND kind=%s AND record_id IN ({marks})",
                [version, kind, *batch],
            )
            items.update((row["record_id"], json.loads(row["document"])) for row in rows)
        return items

    def model(self, model_version):
        rows = self.query("SELECT * FROM model_release WHERE version=%s", (model_version,))
        if not rows:
            raise ValueError("Requested model has not been published")
        return rows[0]

    def run(self, run_id):
        rows = self.query("SELECT * FROM replay_run WHERE run_id=%s", (run_id,))
        if not rows:
            raise KeyError(run_id)
        run = rows[0]
        run["observed"] = json.loads(run["observed"])
        return run

    def hot(self, run_id, until=None):
        sql = "SELECT window_end,payload,committed_ms FROM item_hot_snapshot WHERE run_id=%s"
        args = [run_id]
        if until is not None:
            sql += " AND window_end<=%s"
            args.append(until)
        rows = self.query(sql + " ORDER BY window_end DESC LIMIT 1", args)
        if not rows:
            return {"window_end": None, "items": []}
        result = rows[0]
        result["items"] = json.loads(result.pop("payload"))
        return result

    def publish_model(self, file, version, penalty, low_rank, ranker_file=None):
        identifier(version)
        with sqlite3.connect(Path(file).resolve().as_uri() + "?mode=ro", uri=True) as source:
            manifest_row = source.execute("SELECT value FROM records WHERE kind='manifest' AND id=0").fetchone()
            if manifest_row is None:
                raise ValueError("Snapshot has no manifest")
            manifest = json.loads(manifest_row[0])
            if manifest["model_version"] != version:
                raise ValueError("Snapshot version and requested model version differ")
            if self.query("SELECT version FROM model_release WHERE version=%s", (version,)):
                raise ValueError("Model version already visible")
            self.db.begin()
            try:
                with self.db.cursor() as cursor:
                    cursor.execute("DELETE FROM model_index WHERE version=%s", (version,))
                    rows = source.execute("SELECT kind,id,value FROM records ORDER BY kind,id")
                    count = 0
                    while True:
                        batch = rows.fetchmany(1000)
                        if not batch:
                            break
                        cursor.executemany("INSERT INTO model_index VALUES (%s,%s,%s,%s)",
                                           [(version, *row) for row in batch])
                        count += len(batch)
                    cursor.execute(
                        "INSERT INTO model_release VALUES (%s,%s,%s,%s,%s,%s,%s)",
                        (version, manifest["data_version"], manifest["cutoff"], penalty, low_rank, ranker_file, count),
                    )
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
        return count

    def store_recommendations(self, run_id, event, snapshot):
        at = now_ms()
        key = (run_id, event["user_id"], event["partition_id"], event["offset_num"])
        self.db.ping(reconnect=True)
        self.db.begin()
        try:
            with self.db.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO user_rec_snapshot VALUES (%s,%s,%s,%s,%s,%s) AS incoming
                    ON DUPLICATE KEY UPDATE
                        payload=IF(incoming.partition_id=user_rec_snapshot.partition_id
                                   AND incoming.offset_num>user_rec_snapshot.offset_num,
                                   incoming.payload,user_rec_snapshot.payload),
                        committed_ms=IF(incoming.partition_id=user_rec_snapshot.partition_id
                                        AND incoming.offset_num>user_rec_snapshot.offset_num,
                                        incoming.committed_ms,user_rec_snapshot.committed_ms),
                        offset_num=IF(incoming.partition_id=user_rec_snapshot.partition_id
                                      AND incoming.offset_num>user_rec_snapshot.offset_num,
                                      incoming.offset_num,user_rec_snapshot.offset_num)
                """, (*key, at, json_text(snapshot)))
                if cursor.rowcount:
                    cursor.execute("""
                        INSERT INTO rec_commits VALUES (%s,%s,%s,%s,%s,%s,%s)
                        ON DUPLICATE KEY UPDATE committed_ms=rec_commits.committed_ms
                    """, (*key, event["event_ts"], event.get("sent_ms"), at))
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

    def store_eval_snapshot(self, run_id, event, snapshot):
        key = (run_id, event["user_id"], event["event_ts"])
        self.execute("""
            INSERT IGNORE INTO stream_eval_snapshot
            (run_id,user_id,query_ts,partition_id,offset_num,sent_ms,committed_ms,payload)
            VALUES (%s,%s,%s,%s,%s,%s,NULL,%s)
        """, (*key, event["partition_id"], event["offset_num"], event["sent_ms"], json_text(snapshot)))
        self.execute("""
            UPDATE stream_eval_snapshot SET committed_ms=%s
            WHERE run_id=%s AND user_id=%s AND query_ts=%s AND partition_id=%s AND offset_num=%s
              AND committed_ms IS NULL
        """, (now_ms(), *key, event["partition_id"], event["offset_num"]))

    def commit_recommendation(self, run_id, event, snapshot):
        args = (run_id, event["user_id"], event["partition_id"], event["offset_num"],
                event["event_ts"], event.get("sent_ms"), now_ms(), json_text(snapshot))
        try:
            self._call_recommendation_commit(args)
        except pymysql.err.OperationalError as error:
            if error.args[0] not in (2006, 2013, 2055):
                raise
            # A lost acknowledgement can follow a successful commit. The offset guard makes this replay safe.
            self.db.ping(reconnect=True)
            self._call_recommendation_commit(args)

    def _call_recommendation_commit(self, args):
        with self.db.cursor() as cursor:
            cursor.execute("CALL commit_recommendation_v1(%s,%s,%s,%s,%s,%s,%s,%s)", args)
            while cursor.nextset():
                pass
