"""Insert realistic fake data into every collection.

Every fake document has the field source: "fake", so it can be told apart from
the documents the real Spark jobs write.

Usage:
    python seed_fake_data.py            fake streams on fixed dates (late November 2026)
    python seed_fake_data.py --recent   same data, but the streams end a few minutes ago
    python seed_fake_data.py --clear    only delete the fake documents
"""

import argparse
import math
import random
from datetime import datetime, timedelta, timezone

from pymongo.errors import BulkWriteError

from create_collections import COLLECTIONS
from db import get_database

FAKE = {"source": "fake"}

# The last fake stream ends at this time (unless --recent is used).
FIXED_END_TIME = datetime(2026, 11, 24, 22, 0, tzinfo=timezone.utc)
STREAM_MINUTES = 120

# bot_wave and toxic_spike are (first minute, last minute + 1) of the stream, or None.
STREAMS = [
    {"channel": "fake_streamer_1", "stream_id": "fake-stream-001", "category": "Just Chatting",
     "viewers": 25000, "bot_wave": None, "toxic_spike": (80, 90)},
    {"channel": "fake_streamer_2", "stream_id": "fake-stream-002", "category": "Grand Theft Auto VI",
     "viewers": 4000, "bot_wave": (50, 65), "toxic_spike": None},
    {"channel": "fake_streamer_3", "stream_id": "fake-stream-003", "category": "Music",
     "viewers": 600, "bot_wave": None, "toxic_spike": None},
]

CATEGORIES = ["Just Chatting", "Grand Theft Auto VI", "Music", "League of Legends"]
SIZE_BUCKETS = ["<1k", "1k-10k", "10k-50k", "50k+"]

# Typical chatters per 1000 viewers: small channels have a more active chat.
BUCKET_MEDIAN = {"<1k": 60.0, "1k-10k": 35.0, "10k-50k": 20.0, "50k+": 12.0}
CATEGORY_FACTOR = {"Just Chatting": 1.3, "Grand Theft Auto VI": 1.0,
                   "Music": 0.8, "League of Legends": 0.9}

TOXIC_ALERT_SHARE = 0.10
CLIP_MATCH_SECONDS = 30
TOP_K = 10
BENCHMARK_ITEMS = 150_000

TOKENS = ["LUL", "KEKW", "PogChamp", "OMEGALUL", "Clap", "monkaS", "W"]
CROWD_TEXTS = ["LUL LUL LUL", "W W W W", "KEKW KEKW", "GG GG GG"]
SPAM_TEXTS = ["get free viewers at fake-viewers dot com", "follow me for follow back fake_promo"]
CLIP_TITLES = ["no way", "insane clutch", "chat lost it", "best moment", "he really did that"]


# ---------- small helpers ----------

def size_bucket(viewers):
    if viewers < 1_000:
        return "<1k"
    if viewers < 10_000:
        return "1k-10k"
    if viewers < 50_000:
        return "10k-50k"
    return "50k+"


def in_range(minute, minute_range):
    return minute_range is not None and minute_range[0] <= minute < minute_range[1]


def offset_seconds(stream, time):
    return int((time - stream["started_at"]).total_seconds())


def fake_user_id():
    return str(random.randint(100_000_000, 999_999_999))


def recent_end_time():
    """The last fake stream ends 5 minutes before now (rounded to the minute)."""
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    return now - timedelta(minutes=5)


def make_streams(end_time):
    """Add start and end times. The streams overlap and end 15 minutes apart."""
    streams = []
    for i, info in enumerate(STREAMS):
        ended_at = end_time - timedelta(minutes=15 * i)
        started_at = ended_at - timedelta(minutes=STREAM_MINUTES)
        streams.append({**info, "started_at": started_at, "ended_at": ended_at})
    return streams


# ---------- one function per collection ----------

def make_baselines(end_time):
    docs = []
    for category in CATEGORIES:
        for bucket in SIZE_BUCKETS:
            median = BUCKET_MEDIAN[bucket] * CATEGORY_FACTOR[category] * random.uniform(0.9, 1.1)
            docs.append(baseline_doc(category, bucket, median, end_time))
    # Fallback used when a (category, size_bucket) pair has no baseline.
    docs.append(baseline_doc("__all__", "__all__", 25.0, end_time))
    return docs


def baseline_doc(category, bucket, median, end_time):
    return {
        "category": category,
        "size_bucket": bucket,
        "chatters_per_1k_low": round(median * 0.7, 2),
        "chatters_per_1k_median": round(median, 2),
        "chatters_per_1k_high": round(median * 1.4, 2),
        "n_windows": random.randint(500, 20_000),
        "n_channels": random.randint(5, 150),
        "computed_at": end_time,
        **FAKE,
    }


def find_baseline(baselines, category, bucket):
    for doc in baselines:
        if doc["category"] == category and doc["size_bucket"] == bucket:
            return doc
    return next(doc for doc in baselines if doc["category"] == "__all__")


def risk_level(chatters_per_1k, baseline_low):
    if chatters_per_1k >= baseline_low:
        return "low"
    if chatters_per_1k >= baseline_low * 0.75:
        return "medium"
    return "high"


def make_bot_risk(stream, baselines):
    baseline = find_baseline(baselines, stream["category"], size_bucket(stream["viewers"]))
    low = baseline["chatters_per_1k_low"]
    high = baseline["chatters_per_1k_high"]

    docs = []
    for minute in range(STREAM_MINUTES):
        window_start = stream["started_at"] + timedelta(minutes=minute)
        viewers = int(stream["viewers"] * random.uniform(0.9, 1.1))
        per_1k = random.uniform(low * 0.9, high)
        first_time_share = random.uniform(0.02, 0.08)

        if in_range(minute, stream["bot_wave"]):
            # Viewer bots: the viewer count jumps, but nobody new is chatting.
            viewers = int(viewers * 2.5)
            per_1k = per_1k / 2.5
            first_time_share = random.uniform(0.15, 0.30)

        chatters = int(per_1k * viewers / 1000)
        chatters_per_1k = round(chatters / viewers * 1000, 2)
        docs.append({
            "channel": stream["channel"],
            "category": stream["category"],
            "window_start": window_start,
            "window_end": window_start + timedelta(minutes=1),
            "messages": int(chatters * random.uniform(1.5, 3.0)),
            "chatters_hll": chatters,
            "viewers": viewers,
            "chatters_per_1k": chatters_per_1k,
            "baseline_low": low,
            "baseline_high": high,
            "first_time_share": round(first_time_share, 3),
            "risk_level": risk_level(chatters_per_1k, low),
            **FAKE,
        })
    return docs


def make_toxicity(stream, bot_risk):
    """One document per 5 minutes, using the message counts from bot_risk."""
    docs = []
    for minute in range(0, STREAM_MINUTES, 5):
        messages = sum(doc["messages"] for doc in bot_risk[minute:minute + 5])
        share = random.uniform(0.01, 0.04)
        if in_range(minute, stream["toxic_spike"]):
            share = random.uniform(0.15, 0.25)

        toxic_messages = int(messages * share)
        toxic_share = round(toxic_messages / messages, 4) if messages else 0.0
        window_start = stream["started_at"] + timedelta(minutes=minute)
        docs.append({
            "channel": stream["channel"],
            "window_start": window_start,
            "window_end": window_start + timedelta(minutes=5),
            "messages": messages,
            "toxic_messages": toxic_messages,
            "toxic_share": toxic_share,
            # A few users write most toxic messages.
            "toxic_users_hll": math.ceil(toxic_messages * random.uniform(0.3, 0.7)),
            "alert": toxic_share > TOXIC_ALERT_SHARE,
            "model": "fake_toxicity_model 0.0",
            **FAKE,
        })
    return docs


def make_highlights(stream):
    docs = []
    minutes = sorted(random.sample(range(5, STREAM_MINUTES - 5), random.randint(5, 8)))
    for minute in minutes:
        offset_s = minute * 60 + random.choice(range(0, 60, 10))
        window_start = stream["started_at"] + timedelta(seconds=offset_s)
        baseline_count = random.uniform(2, 8)
        rate_ratio = random.uniform(2.5, 7.0)
        docs.append({
            "channel": stream["channel"],
            "stream_id": stream["stream_id"],
            "window_start": window_start,
            "window_end": window_start + timedelta(seconds=10),
            "offset_s": offset_s,
            "trigger_token": random.choice(TOKENS),
            "token_count": int(baseline_count * random.uniform(5, 20)),
            "baseline_count": round(baseline_count, 2),
            "msg_rate_ratio": round(rate_ratio, 1),
            "strength": "high" if rate_ratio >= 5 else "medium",
            "matched_clip": False,  # filled in by match_clips()
            "clip_url": None,
            **FAKE,
        })
    return docs


def make_clips(stream, highlights):
    # Viewers clipped some of the highlights: those clips are close to a highlight.
    clipped = random.randint(2, len(highlights) - 1)
    offsets = [h["offset_s"] + random.randint(-20, 20) for h in highlights[:clipped]]

    # A few clips of moments the detector missed: far from every highlight.
    total_clips = clipped + random.randint(1, 3)
    while len(offsets) < total_clips:
        offset = random.randint(60, STREAM_MINUTES * 60 - 60)
        if all(abs(offset - h["offset_s"]) > CLIP_MATCH_SECONDS for h in highlights):
            offsets.append(offset)

    docs = []
    for n, offset in enumerate(offsets, start=1):
        clip_id = f"{stream['stream_id']}-clip-{n}"
        docs.append({
            "clip_id": clip_id,
            "channel": stream["channel"],
            "stream_id": stream["stream_id"],
            "created_at": stream["started_at"] + timedelta(seconds=offset + 60),
            "vod_offset_s": offset,
            "duration_s": float(random.choice([15, 30, 60])),
            "title": random.choice(CLIP_TITLES),
            "url": f"https://clips.twitch.tv/{clip_id}",
            "view_count": random.randint(10, 5000),
            **FAKE,
        })
    return docs


def is_match(highlight, clip):
    return abs(highlight["offset_s"] - clip["vod_offset_s"]) <= CLIP_MATCH_SECONDS


def match_clips(highlights, clips):
    """Fill matched_clip and clip_url, like the real report job will."""
    for highlight in highlights:
        for clip in clips:
            if is_match(highlight, clip):
                highlight["matched_clip"] = True
                highlight["clip_url"] = clip["url"]
                break


def make_top_chatters(stream):
    docs = []
    messages = random.randint(300, 600)
    for rank in range(1, TOP_K + 1):
        label = "spammy" if random.random() < 0.3 else "engaged"
        docs.append({
            "channel": stream["channel"],
            "stream_id": stream["stream_id"],
            "user_id": fake_user_id(),
            "username": f"fake_viewer_{random.randint(1000, 9999)}",
            "messages_est": messages,
            "rank": rank,
            "toxic_messages": random.randint(0, 5),
            "label": label,
            "updated_at": stream["ended_at"],
            **FAKE,
        })
        messages = int(messages * random.uniform(0.7, 0.95))
    return docs


def make_spam_clusters(stream):
    """Two harmless crowd reactions and one suspicious cluster per stream."""
    docs = []
    for n in range(1, 4):
        suspicious = n == 3
        minute = random.randrange(0, STREAM_MINUTES, 5)
        if suspicious and stream["bot_wave"]:
            minute = stream["bot_wave"][0] // 5 * 5  # inside the bot wave

        if suspicious:
            accounts = random.randint(8, 25)
            text = random.choice(SPAM_TEXTS)
            new_share = random.uniform(0.7, 0.95)
            jaccard = random.uniform(0.9, 0.99)
        else:
            accounts = random.randint(40, 150)
            text = random.choice(CROWD_TEXTS)
            new_share = random.uniform(0.02, 0.15)
            jaccard = random.uniform(0.6, 0.85)

        window_start = stream["started_at"] + timedelta(minutes=minute)
        docs.append({
            "channel": stream["channel"],
            "window_start": window_start,
            "window_end": window_start + timedelta(minutes=5),
            "cluster_id": f"{stream['stream_id']}-cluster-{n}",
            "accounts": accounts,
            "messages": accounts * random.randint(1, 3),
            "sample_text": text,
            "user_ids": [fake_user_id() for _ in range(min(accounts, 50))],
            "new_account_share": round(new_share, 3),
            "avg_jaccard": round(jaccard, 3),
            "kind": "suspicious" if suspicious else "crowd_reaction",
            **FAKE,
        })
    return docs


def overall_risk(bot_risk):
    high = sum(1 for doc in bot_risk if doc["risk_level"] == "high")
    medium = sum(1 for doc in bot_risk if doc["risk_level"] == "medium")
    if high >= 5:
        return "high"
    if high + medium >= 20:  # a sixth of the stream
        return "medium"
    return "low"


def suspicious_periods(stream, bot_risk):
    """Merge consecutive high-risk minutes into periods."""
    periods = []
    for doc in bot_risk:
        if doc["risk_level"] != "high":
            continue
        start = offset_seconds(stream, doc["window_start"])
        if periods and periods[-1]["end_offset_s"] == start:
            periods[-1]["end_offset_s"] = start + 60
        else:
            periods.append({"start_offset_s": start, "end_offset_s": start + 60,
                            "reason": "chatters per 1k viewers far below baseline"})
    return periods


def make_stream_report(stream, bot_risk, toxicity, highlights, clips, top_chatters):
    """Summary of one stream, computed from the documents generated above."""
    viewers = [doc["viewers"] for doc in bot_risk]
    total_messages = sum(doc["messages"] for doc in bot_risk)
    toxic_messages = sum(doc["toxic_messages"] for doc in toxicity)
    peak = max(toxicity, key=lambda doc: doc["toxic_share"])
    matched_highlights = sum(1 for h in highlights if h["matched_clip"])
    matched_clips = sum(1 for c in clips if any(is_match(h, c) for h in highlights))

    return {
        "channel": stream["channel"],
        "stream_id": stream["stream_id"],
        "category": stream["category"],
        "started_at": stream["started_at"],
        "ended_at": stream["ended_at"],
        "duration_s": STREAM_MINUTES * 60,
        "total_messages": total_messages,
        # Distinct chatters over the whole stream are more than in any single minute.
        "distinct_chatters": int(max(doc["chatters_hll"] for doc in bot_risk) * random.uniform(3, 5)),
        "avg_viewers": int(sum(viewers) / len(viewers)),
        "peak_viewers": max(viewers),
        "bot_risk_level": overall_risk(bot_risk),
        "suspicious_periods": suspicious_periods(stream, bot_risk),
        "highlights": [{"offset_s": h["offset_s"], "trigger_token": h["trigger_token"],
                        "strength": h["strength"], "matched_clip": h["matched_clip"]}
                       for h in highlights],
        "highlight_precision": round(matched_highlights / len(highlights), 3),
        "highlight_recall": round(matched_clips / len(clips), 3),
        "toxic_share": round(toxic_messages / total_messages, 4),
        "toxicity_peak": {"offset_s": offset_seconds(stream, peak["window_start"]),
                          "toxic_share": peak["toxic_share"]},
        "top_chatters": [{"username": c["username"], "messages_est": c["messages_est"],
                          "label": c["label"]} for c in top_chatters],
        "generated_at": stream["ended_at"] + timedelta(minutes=2),
        **FAKE,
    }


def make_pds_benchmarks(end_time):
    docs = []

    # HyperLogLog: memory depends on the relative standard deviation (rsd).
    for rsd in [0.01, 0.02, 0.05]:
        registers = (1.04 / rsd) ** 2
        docs.append(benchmark_doc("hll", "distinct chatters per minute", {"rsd": rsd},
                                  "mean relative error", rsd * random.uniform(0.5, 0.9),
                                  memory_approx=int(registers * 6 / 8),
                                  memory_exact=80_000 * 48, end_time=end_time))

    # Count-Min Sketch: width = e / eps, depth = ln(1 / (1 - confidence)).
    for eps in [0.01, 0.001, 0.0001]:
        width = math.ceil(math.e / eps)
        depth = math.ceil(math.log(1 / (1 - 0.99)))
        docs.append(benchmark_doc("cms", "token counts per 10 seconds",
                                  {"eps": eps, "confidence": 0.99},
                                  "mean relative error", eps * random.uniform(2, 6),
                                  memory_approx=width * depth * 8,
                                  memory_exact=200_000 * 64, end_time=end_time))

    # Bloom filter: bits = -n * ln(p) / ln(2)^2.
    for fpp in [0.1, 0.01, 0.001]:
        bits = math.ceil(-100_000 * math.log(fpp) / math.log(2) ** 2)
        docs.append(benchmark_doc("bloom", "first-time chatter check",
                                  {"fpp": fpp, "expected_items": 100_000},
                                  "false positive rate", fpp * random.uniform(0.85, 1.15),
                                  memory_approx=bits // 8,
                                  memory_exact=100_000 * 48, end_time=end_time))

    # MinHash LSH: more hash tables find more similar pairs (higher recall).
    for tables, recall in [(3, 0.78), (5, 0.89), (10, 0.96)]:
        docs.append(benchmark_doc("lsh", "near-duplicate spam messages",
                                  {"num_hash_tables": tables, "threshold": 0.6},
                                  "recall", recall * random.uniform(0.97, 1.0),
                                  memory_approx=tables * BENCHMARK_ITEMS * 16,
                                  memory_exact=BENCHMARK_ITEMS * 200, end_time=end_time))
    return docs


def benchmark_doc(structure, experiment, params, error_metric, error,
                  memory_approx, memory_exact, end_time):
    return {
        "structure": structure,
        "experiment": experiment,
        "dataset": "data/sample/session_30min.jsonl",
        "params": params,
        "n_items": BENCHMARK_ITEMS,
        "error_metric": error_metric,
        "error": round(error, 5),
        "memory_bytes_approx": memory_approx,
        "memory_bytes_exact": memory_exact,
        "time_ms_approx": random.randint(400, 3000),
        "time_ms_exact": random.randint(3000, 20_000),
        "run_at": end_time - timedelta(days=random.randint(1, 6), minutes=random.randint(0, 600)),
        **FAKE,
    }


# ---------- build, write, clear ----------

def build_fake_data(end_time):
    """Return {collection name: list of documents}."""
    random.seed(42)  # same data on every run
    data = {name: [] for name in COLLECTIONS}
    data["baselines"] = make_baselines(end_time)
    data["pds_benchmarks"] = make_pds_benchmarks(end_time)

    for stream in make_streams(end_time):
        bot_risk = make_bot_risk(stream, data["baselines"])
        toxicity = make_toxicity(stream, bot_risk)
        highlights = make_highlights(stream)
        clips = make_clips(stream, highlights)
        match_clips(highlights, clips)
        top_chatters = make_top_chatters(stream)

        data["bot_risk"] += bot_risk
        data["toxicity"] += toxicity
        data["highlights"] += highlights
        data["clips"] += clips
        data["top_chatters"] += top_chatters
        data["spam_clusters"] += make_spam_clusters(stream)
        data["stream_reports"].append(
            make_stream_report(stream, bot_risk, toxicity, highlights, clips, top_chatters))
    return data


def clear_fake_data(db):
    """Delete only documents with source: "fake". Real documents are never touched."""
    for name in COLLECTIONS:
        deleted = db[name].delete_many(FAKE).deleted_count
        print(f"  {name}: deleted {deleted} fake documents")


def insert_fake_data(db, name, docs):
    """Insert the documents. If a real document already has the same key, keep the real one."""
    try:
        inserted = len(db[name].insert_many(docs, ordered=False).inserted_ids)
        skipped = 0
    except BulkWriteError as error:
        errors = error.details["writeErrors"]
        if any(e["code"] != 11000 for e in errors):  # 11000 = duplicate key
            raise
        inserted = error.details["nInserted"]
        skipped = len(errors)
    print(f"  {name}: inserted {inserted}, skipped {skipped} (key already used by real data)")


def main():
    parser = argparse.ArgumentParser(description="Insert or delete fake MongoDB data.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--recent", action="store_true",
                       help="shift the fake streams so they end a few minutes ago")
    group.add_argument("--clear", action="store_true",
                       help="only delete the fake documents")
    args = parser.parse_args()

    db = get_database()
    print(f"Database: {db.name}")

    # Always start from a clean state, so running the script twice gives the same result.
    print("Deleting old fake data:")
    clear_fake_data(db)
    if args.clear:
        return

    end_time = recent_end_time() if args.recent else FIXED_END_TIME
    print(f"Inserting fake data (last stream ends {end_time:%Y-%m-%d %H:%M} UTC):")
    for name, docs in build_fake_data(end_time).items():
        insert_fake_data(db, name, docs)


if __name__ == "__main__":
    main()
