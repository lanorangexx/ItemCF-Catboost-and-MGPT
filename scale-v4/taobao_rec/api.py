"""Flask read and interaction API for project dashboards."""
import argparse
import json
from datetime import date

from flask import Flask, g, jsonify, request

from taobao_rec.recommender import WEIGHTS
from taobao_rec.replay import create_producer, send
from taobao_rec.store import Store, config, identifier

app = Flask(__name__)


def store():
    if "db" not in g:
        g.db = Store(config())
    return g.db


@app.teardown_appcontext
def release_db(_exc):
    if "db" in g:
        g.db.close()


@app.errorhandler(ValueError)
def bad_input(error):
    return jsonify(error=str(error)), 400


@app.errorhandler(KeyError)
def missing(error):
    return jsonify(error=str(error)), 404


@app.get("/health")
def health():
    return jsonify(mysql=store().query("SELECT 1 AS ready")[0]["ready"] == 1)


@app.get("/analytics/behavior")
def behavior():
    version = identifier(request.args.get("version"))
    low = date.fromisoformat(request.args["from"])
    high = date.fromisoformat(request.args["through"])
    if high < low:
        raise ValueError("through must be at or after from")
    category = int(request.args.get("category", -1))
    rows = store().query("""
        SELECT date, category_id, clicked_groups, clicked_then_cart_groups,
               clicked_then_bought_groups, clicked_cart_bought_groups
        FROM conversion_daily
        WHERE data_version=%s AND date BETWEEN %s AND %s AND category_id=%s
        ORDER BY date
    """, (version, low, high, category))
    for row in rows:
        row["date"] = row["date"].isoformat()
        row["cvr"] = row["clicked_then_bought_groups"] / row["clicked_groups"] if row["clicked_groups"] else None
    clicked = sum(row["clicked_groups"] for row in rows)
    bought = sum(row["clicked_then_bought_groups"] for row in rows)
    return jsonify(data_version=version, category_id=None if category == -1 else category,
                   clicked_groups=clicked, bought_groups=bought,
                   cvr=bought / clicked if clicked else None, daily=rows)


@app.get("/runs/<run>/users/<int:user>/recommendations")
def recommendations(run, user):
    db = store()
    context = db.run(identifier(run))
    rows = db.query("SELECT * FROM user_rec_snapshot WHERE run_id=%s AND user_id=%s", (run, user))
    if not rows:
        prior = db.fetch(context["model_version"], "prior", [-1]).get(-1, [])
        return jsonify(status="waiting", model_version=context["model_version"], top=prior[:10])
    row = rows[0]
    payload = json.loads(row["payload"])
    payload["committed_ms"] = row["committed_ms"]
    return jsonify(payload)


@app.get("/runs/<run>/hot-items")
def hot(run):
    return jsonify(store().hot(identifier(run)))


@app.get("/experiments/<experiment>/metrics")
def experiments(experiment):
    rows = store().query("""
        SELECT metrics FROM rec_eval_metrics WHERE experiment=%s ORDER BY window_seconds DESC,algorithm
    """, (identifier(experiment),))
    return jsonify(experiment=experiment, metrics=[json.loads(row["metrics"]) for row in rows])


def send_interaction(run, user, action=None, item=None, category=None):
    db = store()
    context = db.run(identifier(run))
    if context["mode"] != "demo" or context["status"] != "interactive":
        raise ValueError("Action requires an interactive replay run")
    if user not in context["observed"]:
        raise ValueError("User is outside this replay's observation list")
    db.execute("UPDATE replay_run SET logical_ts=logical_ts+1 WHERE run_id=%s", (run,))
    clock = db.run(run)["logical_ts"]
    event = {"kind": "refresh", "user_id": user, "event_ts": clock}
    if action:
        event.update(kind="behavior", behavior=action, item_id=item, category_id=category)
    producer = create_producer(config())
    receipts = []

    def delivered(error, message):
        receipts.append((error, message.partition(), message.offset()))

    send(producer, run, event, delivered)
    if producer.flush(12) or not receipts or receipts[0][0] is not None:
        return jsonify(error="Kafka acknowledgement timed out"), 503
    _, partition, offset = receipts[0]
    return jsonify(run_id=run, user_id=user, event_ts=clock, partition=partition, offset=offset), 202


@app.post("/runs/<run>/users/<int:user>/refresh")
def refresh(run, user):
    return send_interaction(run, user)


@app.post("/runs/<run>/users/<int:user>/events")
def events(run, user):
    value = request.get_json()
    if not isinstance(value, dict):
        raise ValueError("A JSON object is required")
    action = value.get("behavior")
    item, category = value.get("item_id"), value.get("category_id")
    if action not in WEIGHTS or type(item) is not int or item < 0 or type(category) is not int or category < 0:
        raise ValueError("Provide a supported behavior, nonnegative item_id and category_id")
    return send_interaction(run, user, action, item, category)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=5050)
    args = parser.parse_args()
    app.run(host="127.0.0.1", port=args.port, use_reloader=False)


if __name__ == "__main__":
    main()
