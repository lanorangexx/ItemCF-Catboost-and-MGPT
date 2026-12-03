"""Shared candidate generation, scoring and query-time user state."""
import math
from collections import defaultdict

WEIGHTS = {"pv": 1, "fav": 2, "cart": 3, "buy": 5}
SHORT = 1800
INTENT = 86400
FEATURES = (
    "itemcf", "category", "hot", "als", "low_rank", "fixed_score",
    "itemcf_rank", "category_rank", "hot_rank", "intent_rank", "low_rank_rank",
    "pv_age", "fav_age", "cart_age", "short_items",
)


def _normalise(values):
    total = sum(values.values())
    return {key: score / total for key, score in values.items()} if total else {}


def user_state(events, now, preferences=(), history_seeds=(), known_categories=None):
    known_categories = known_categories or {}
    items = {}
    for item, category, action, timestamp in events:
        if not now - INTENT <= timestamp <= now or action not in WEIGHTS:
            continue
        record = items.setdefault(item, {"last": (timestamp, -category), "times": {}})
        record["last"] = max(record["last"], (timestamp, -category))
        record["times"][action] = max(timestamp, record["times"].get(action, timestamp))

    recent = sorted(
        (item for item, rec in items.items() if rec["last"][0] >= now - SHORT),
        key=lambda item: (-items[item]["last"][0], item),
    )[:50]
    strengths = {}
    categories = defaultdict(float)
    for item in recent:
        rec = items[item]
        strength = sum(
            WEIGHTS[action] * 2 ** (-(now - timestamp) / 600)
            for action, timestamp in rec["times"].items()
            if timestamp >= now - SHORT
        )
        strengths[item] = strength
        categories[known_categories.get(item, -rec["last"][1])] += strength

    seeds = sorted(recent, key=lambda item: (-strengths[item], -items[item]["last"][0], item))[:5]
    seeds = [(item, strengths[item]) for item in seeds] or list(history_seeds[:5])
    short_prefs = _normalise(categories)
    long_prefs = dict(preferences)
    if short_prefs and long_prefs:
        fused = {category: 0.6 * short_prefs.get(category, 0) + 0.4 * long_prefs.get(category, 0)
                 for category in short_prefs.keys() | long_prefs.keys()}
    else:
        fused = short_prefs or long_prefs

    intent = []
    bought = set()
    for item, rec in items.items():
        times = rec["times"]
        buy = times.get("buy", -1)
        if buy >= now - SHORT:
            bought.add(item)
        pending = [action for action in ("cart", "fav") if times.get(action, -1) > buy]
        if pending:
            score = max(WEIGHTS[action] * 2 ** (-(now - times[action]) / 21600) for action in pending)
            intent.append((item, score, max(times[action] for action in pending)))
    intent.sort(key=lambda value: (-value[2], value[0]))
    intent = sorted(intent[:50], key=lambda value: (-value[1], -value[2], value[0]))[:20]
    return {
        "items": items, "recent": recent, "seeds": seeds, "prefs": fused,
        "long_prefs": long_prefs, "short_prefs": short_prefs,
        "intent": intent, "bought": bought, "now": now,
    }


def _percentiles(pool, user_factor, factors):
    values = []
    if user_factor:
        for item in pool:
            vector = factors.get(item)
            if vector and len(vector) == len(user_factor):
                score = sum(a * b for a, b in zip(vector, user_factor))
                if math.isfinite(score):
                    values.append((score, item))
    values.sort()
    index = 0
    percentiles = {}
    while index < len(values):
        end = index + 1
        while end < len(values) and values[end][0] == values[index][0]:
            end += 1
        percentile = (index + end - 1) / (2 * (len(values) - 1)) if len(values) > 1 else 0.5
        for _, item in values[index:end]:
            percentiles[item] = percentile
        index = end
    return percentiles


def _row(pool, item, category, source, score, source_rank, seed=None):
    if item not in pool:
        pool[item] = {
            "item_id": item, "category_id": category, "sources": {},
            "ranks": {}, "seed": None, "contribution": 0.0,
        }
    row = pool[item]
    row["sources"][source] = row["sources"].get(source, 0.0) + score
    row["ranks"][source] = min(source_rank, row["ranks"].get(source, source_rank))
    if seed is not None and score > row["contribution"]:
        row["seed"], row["contribution"] = seed, score


def _features(pool, state, user_factor, factors, hot):
    item_max = max((row["sources"].get("itemcf", 0) for row in pool.values()), default=0)
    pref_max = max((state["prefs"].get(row["category_id"], 0) for row in pool.values()), default=0)
    heat_max = max((math.log1p(value) for value in hot.values()), default=0)
    signals = _percentiles(pool, user_factor, factors)
    weights = [0.70 if item_max else 0.0, 0.20 if pref_max else 0.0, 0.10 if heat_max else 0.0]
    total = sum(weights)
    for item, row in pool.items():
        ranks, channels = row["ranks"], row["sources"]
        i = channels.get("itemcf", 0) / item_max if item_max else 0.0
        c = state["prefs"].get(row["category_id"], 0) / pref_max if pref_max else 0.0
        h = math.log1p(hot.get(item, 0)) / heat_max if heat_max else 0.0
        a = signals.get(item, 0.5)
        base = sum(s * w for s, w in zip((i, c, h), weights)) / total if total else 0.0
        score = base + 0.10 * (a - 0.5)
        times = state["items"].get(item, {}).get("times", {})
        ages = [state["now"] - times[key] if key in times else -1 for key in ("pv", "fav", "cart")]
        row["feature_values"] = [
            i, c, h, a, channels.get("low_rank", 0.0), score,
            *[ranks.get(key, 0) for key in ("itemcf", "category", "hot", "intent", "low_rank")],
            *ages, len(state["recent"]),
        ]
        row["score"] = score


def plan_candidates(state, neighbors, category_top, hot_top, prior, item_categories,
                    factors, user_factor=None, low_rank=None, cap=280):
    pool = {}
    bought = state["bought"]

    def add(item, category, source, score, rank, seed=None):
        if item not in bought:
            _row(pool, item, item_categories.get(item, category), source, score, rank, seed)

    denominator = sum(score for _, score in state["seeds"]) or 1.0
    for seed, strength in state["seeds"]:
        for item, similarity, rank in neighbors.get(seed, ())[:40]:
            add(item, -1, "itemcf", strength * similarity / denominator, rank, seed)

    for category in sorted(state["prefs"], key=lambda key: (-state["prefs"][key], key))[:2]:
        for item, score, rank in category_top.get(category, ())[:20]:
            add(item, category, "category", score, rank)

    global_top = hot_top or prior
    hot = {item: score for item, _, score in global_top}
    for rank, (item, category, score) in enumerate(global_top[:40], 1):
        add(item, category, "hot", score, rank)
    for rank, (item, score, _) in enumerate(state["intent"], 1):
        add(item, -state["items"][item]["last"][1], "intent", score, rank)

    _features(pool, state, user_factor, factors, hot)
    removable = sorted(
        (item for item, row in pool.items() if "intent" not in row["sources"]),
        key=lambda item: (
            0 if set(pool[item]["sources"]) == {"hot"} else 1,
            pool[item]["score"], -item,
        ),
    )
    for item in removable[:max(0, len(pool) - cap)]:
        del pool[item]

    if low_rank:
        alternatives = {}
        for seed, strength in state["seeds"]:
            for item, similarity, rank in low_rank.get(seed, ())[:10]:
                if item not in bought and item not in pool:
                    value = (strength * similarity, -rank, -seed)
                    if item not in alternatives or value > alternatives[item]:
                        alternatives[item] = value
        replace = [item for item in removable if item in pool]
        choices = sorted(alternatives, key=lambda item: (-alternatives[item][0], item))
        for item, removed in zip(choices[:20], replace):
            score, rank, seed = alternatives[item]
            del pool[removed]
            add(item, -1, "low_rank", score, -rank, -seed)

    if len(pool) < 10:
        for rank, (item, category, score) in enumerate(global_top + prior, 1):
            if item not in pool:
                add(item, category, "hot", score, rank)
            if len(pool) >= 10:
                break
    _features(pool, state, user_factor, factors, hot)
    return pool


def recommend(state, neighbors, category_top, hot_top, prior, item_categories,
              factors, user_factor=None, low_rank=None, scorer=None):
    pool = plan_candidates(state, neighbors, category_top, hot_top, prior, item_categories,
                           factors, user_factor, low_rank)
    if scorer and pool:
        values = scorer([row["feature_values"] for row in pool.values()])
        for row, score in zip(pool.values(), values):
            row["score"] = float(score)
    for row in pool.values():
        row["score"] = round(row["score"], 6)
    ordered = sorted(pool.values(), key=lambda row: (-row["score"], row["item_id"]))
    return {"top": ordered[:10], "candidates": ordered}


def baseline_standard(state, neighbors, prior):
    scores = defaultdict(float)
    for seed in state["recent"][:5] or [item for item, _ in state["seeds"]]:
        for item, score, _ in neighbors.get(seed, ())[:40]:
            if item not in state["bought"]:
                scores[item] += score
    ranked = sorted(scores, key=lambda item: (-scores[item], item))
    return baseline_result(ranked, state["bought"], prior)


def baseline_result(ranked, bought, prior):
    candidates = list(dict.fromkeys(item for item in ranked if item not in bought))
    if len(candidates) < 10:
        seen = set(candidates)
        for item, _, _ in prior:
            if item not in seen and item not in bought:
                seen.add(item)
                candidates.append(item)
            if len(candidates) >= 10:
                break
    return candidates[:10], candidates


def window_heat(recent, previous):
    """Both inputs are behavior counts ordered as WEIGHTS."""
    a = sum(count * weight for count, weight in zip(recent, WEIGHTS.values()))
    b = sum(count * weight for count, weight in zip(previous, WEIGHTS.values())) / 6
    return a * (1 + 0.5 * min(2, max(0, math.log((a + 10) / (b + 10)))))
