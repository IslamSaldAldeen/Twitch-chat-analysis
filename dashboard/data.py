"""Shared code for the dashboard pages: MongoDB access, the real/sample data switch and small helpers."""

import contextlib
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# The project .env sits in the repo root, one folder above this file.
# Variables that are already set (e.g. in tests) are not overwritten.
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

DEFAULT_URI = "mongodb://localhost:27017"
DEFAULT_DATABASE = "twitch_chat_pulse"

COLLECTIONS = ["bot_risk", "baselines", "highlights", "toxicity", "top_chatters",
               "spam_clusters", "stream_reports", "clips", "pds_benchmarks"]

REAL = "Real data"
SAMPLE = "Sample data"
DATA_OPTIONS = [REAL, SAMPLE]

CACHE_SECONDS = 10

ACCENT = "#a78bfa"
CARD = "#171a23"
TEXT = "#e6e8ee"
MUTED = "#8b90a0"
RED = "#f87171"
ORANGE = "#f59e0b"
GREEN = "#34d399"

RISK_ORDER = {"high": 0, "medium": 1, "low": 2}

# Which job writes each collection, shown when a section has no data.
PRODUCERS = {
    "bot_risk": "the bot risk streaming job (BotRiskStreaming)",
    "baselines": "the baselines batch job (BaselinesJob)",
    "highlights": "the chat highlights streaming job (ChatHighlightsStreaming)",
    "toxicity": "the toxicity streaming job (ToxicityStreamingJob)",
    "spam_clusters": "the spam clusters streaming job (SpamClustersStreaming)",
    "stream_reports": "the stream reports batch job (StreamReportsJob)",
    "clips": "the clips fetcher (producer/fetch_clips.py)",
    "pds_benchmarks": "the benchmark jobs (e.g. BloomFilterBenchmark, SpamLshBenchmark)",
}


# ---------- connection ----------

def settings():
    """(uri, database name), read on every call so a changed environment is picked up."""
    return (os.getenv("MONGODB_URI", DEFAULT_URI),
            os.getenv("MONGODB_DATABASE", DEFAULT_DATABASE))


def host_port(uri):
    """Only the host:port part of a MongoDB URI, without the scheme, user, password, path or options."""
    rest = uri.split("://", 1)[-1]
    hosts = rest.split("/", 1)[0].split("?", 1)[0]
    return hosts.rsplit("@", 1)[-1]


def _without_credentials(text):
    """Removes user:password@ from any URI in a message."""
    return re.sub(r"(mongodb(?:\+srv)?://)[^@/\s]*@", r"\1", text)


@st.cache_resource(show_spinner=False)
def _client(uri):
    # Fail after a few seconds instead of hanging; return dates as UTC datetimes.
    return MongoClient(uri, serverSelectionTimeoutMS=3000, tz_aware=True)


def _db(uri, db_name):
    return _client(uri)[db_name]


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def _ping(uri):
    try:
        _client(uri).admin.command("ping")
        return None
    except PyMongoError as error:
        return _without_credentials(str(error).split(",")[0])


def source_filter(mode):
    """Sample data has source: "fake"; real data has no source or any other source."""
    if mode == SAMPLE:
        return {"source": "fake"}
    return {"source": {"$ne": "fake"}}


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def _has_real_data(uri, db_name):
    db = _db(uri, db_name)
    return any(db[name].find_one(source_filter(REAL), {"_id": 1}) for name in COLLECTIONS)


# ---------- page setup ----------

def page_setup(title, icon):
    """Page config, the MongoDB check and the sidebar data switch. Returns the data mode."""
    st.set_page_config(page_title=f"{title} · TwitchChatPulse", page_icon=icon, layout="wide")
    _style()
    uri, db_name = settings()

    error = _ping(uri)
    if error:
        st.title(title)
        st.warning(f"MongoDB is not reachable at {host_port(uri)}. Start it with `docker compose up -d`, "
                   f"then reload this page.")
        st.caption(error)
        st.stop()

    # The choice is kept in a plain session key, so it survives switching pages.
    if "data_mode" not in st.session_state:
        st.session_state.data_mode = REAL if _has_real_data(uri, db_name) else SAMPLE
    mode = st.sidebar.radio("Data", DATA_OPTIONS,
                            index=DATA_OPTIONS.index(st.session_state.data_mode),
                            key="data_mode_radio",
                            help="Sample data is the fake data from mongodb/seed_fake_data.py.")
    st.session_state.data_mode = mode
    st.sidebar.caption(f"Database: `{db_name}`")
    return mode


def _style():
    st.markdown(f"""
<style>
[data-testid="stMetric"] {{
    background: {CARD}; border: 1px solid #262a36; border-radius: 10px; padding: 14px 16px;
}}
[data-testid="stMetricLabel"] p {{ color: {MUTED}; }}
.card-note {{ color: {MUTED}; font-size: 0.85rem; margin-top: -6px; }}
.alert-line {{
    background: {CARD}; border-left: 3px solid {ACCENT}; border-radius: 6px;
    padding: 8px 12px; margin-bottom: 6px;
}}
.alert-line .when {{ color: {MUTED}; font-size: 0.8rem; margin-right: 8px; }}
</style>""", unsafe_allow_html=True)


def no_data(collection, what="No data yet"):
    """The standard empty-state message, naming the job that fills the collection."""
    st.info(f"**{what}.** This section is filled by {PRODUCERS[collection]}, "
            f"which writes the `{collection}` collection.")


def card(column, label, value, note=None, help=None):
    """A metric card with an optional note below it, in a column (or the page when None)."""
    with column if column is not None else contextlib.nullcontext():
        st.metric(label, value, help=help)
        if note:
            st.markdown(f'<div class="card-note">{note}</div>', unsafe_allow_html=True)


# ---------- queries ----------

@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def _find(uri, db_name, mode, collection, query, sort=None, limit=0):
    criteria = {**query, **source_filter(mode)}
    cursor = _db(uri, db_name)[collection].find(criteria, {"_id": 0}, sort=sort, limit=limit)
    return list(cursor)


def find(mode, collection, query=None, sort=None, limit=0):
    """Documents of one collection, filtered by the data mode. Cached for a few seconds."""
    uri, db_name = settings()
    return _find(uri, db_name, mode, collection, query or {}, sort, limit)


def find_df(mode, collection, query=None, sort=None, limit=0):
    return pd.DataFrame(find(mode, collection, query, sort, limit))


def now():
    return datetime.now(timezone.utc)


def minutes_ago(minutes):
    """A time rounded down to 10 seconds, so cached queries can be reused for a while."""
    t = now() - timedelta(minutes=minutes)
    return t.replace(second=t.second - t.second % 10, microsecond=0)


# ---------- formatting ----------

def hms(seconds):
    """Seconds to h:mm:ss."""
    if seconds is None or pd.isna(seconds):
        return "–"
    seconds = int(seconds)
    return f"{seconds // 3600}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}"


def risk_label(level):
    return str(level).capitalize() if level else "–"


def hhmm(time):
    return time.astimezone(timezone.utc).strftime("%H:%M") if time is not None else "–"


def pct(value, digits=1):
    if value is None or pd.isna(value):
        return "–"
    return f"{value * 100:.{digits}f}%"


def number(value):
    if value is None or pd.isna(value):
        return "–"
    return f"{int(value):,}"


def human_bytes(n):
    for unit in ["B", "KB", "MB", "GB"]:
        if abs(n) < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
