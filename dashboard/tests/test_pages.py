"""Runs every dashboard page with Streamlit's testing API.

- with the sample data (run `py mongodb/seed_fake_data.py --recent` first; skipped if there is none),
- with an empty, temporary database (deleted afterwards),
- with MongoDB unreachable.

Run from the repo root:  dashboard\\.venv\\Scripts\\python -m pytest dashboard/tests -v
"""

import json
import os
import uuid
from pathlib import Path

import pytest
from pymongo import MongoClient
from streamlit.testing.v1 import AppTest

DASHBOARD = Path(__file__).resolve().parent.parent
APP = DASHBOARD / "app.py"
CHANNEL_REPORT = DASHBOARD / "pages" / "1_Channel_report.py"
STRUCTURES = DASHBOARD / "pages" / "2_Probabilistic_structures.py"

# Importing data loads the project .env, so the defaults below match what the pages use.
import sys  # noqa: E402

sys.path.insert(0, str(DASHBOARD))
import data  # noqa: E402

URI = os.getenv("MONGODB_URI", data.DEFAULT_URI)
DATABASE = os.getenv("MONGODB_DATABASE", data.DEFAULT_DATABASE)
TIMEOUT = 60


def run(page, mode=None):
    at = AppTest.from_file(str(page), default_timeout=TIMEOUT)
    if mode:
        at.session_state["data_mode"] = mode
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def texts(at):
    """All visible text of the page, as one list of strings."""
    parts = []
    for kind in ["title", "header", "subheader", "caption", "markdown", "info", "warning"]:
        parts += [element.value for element in getattr(at, kind)]
    parts += [m.label for m in at.metric]
    return parts


def contains(at, text):
    return any(text in part for part in texts(at))


def no_data_count(at):
    return sum("No data yet" in info.value for info in at.info)


# ---------- sample data ----------

@pytest.fixture(scope="module")
def sample_database(monkeypatch_module):
    client = MongoClient(URI, serverSelectionTimeoutMS=3000)
    try:
        client.admin.command("ping")
    except Exception:
        pytest.skip(f"MongoDB not reachable at {URI}")
    if not client[DATABASE]["stream_reports"].find_one({"source": "fake"}):
        pytest.skip("no sample data: run mongodb/seed_fake_data.py --recent first")
    monkeypatch_module.setenv("MONGODB_DATABASE", DATABASE)
    return DATABASE


@pytest.fixture(scope="module")
def monkeypatch_module():
    with pytest.MonkeyPatch.context() as patch:
        yield patch


def test_overview_sample(sample_database):
    at = run(APP, data.SAMPLE)
    assert at.title[0].value == "Overview"
    assert not any("No live channels" in i.value for i in at.info), \
        "sample data is older than 10 minutes: rerun mongodb/seed_fake_data.py --recent"
    assert [m.label for m in at.metric] == ["Messages per second", "Distinct chatters",
                                            "Open alerts", "Highlights"]
    assert contains(at, "HyperLogLog estimate, summed per channel")
    assert contains(at, "Live channels") and contains(at, "Alerts")
    assert len(at.dataframe) == 1, "live channels table"
    live = at.dataframe[0].value
    assert {"Channel", "Category", "Viewers", "Chatters per 1K", "Normal range", "Bot risk",
            "Toxic share", "Highlights (1 h)"} <= set(live.columns)
    assert "fake_streamer_1" in set(live["Channel"])
    assert any("alert-line" in m.value for m in at.markdown), "alerts list"
    assert no_data_count(at) == 0


def test_channel_report_sample(sample_database):
    at = run(CHANNEL_REPORT, data.SAMPLE)
    assert at.title[0].value == "Channel report"
    assert len(at.selectbox) == 1 and len(at.selectbox[0].options) == 3
    for label in ["Bot risk", "Avg chatters per 1K", "Toxic share", "Highlights", "Messages",
                  "Distinct chatters", "Avg viewers", "Peak viewers", "Duration"]:
        assert label in [m.label for m in at.metric], label
    for section in ["Chatters per 1K viewers", "Highlights", "Toxicity per 5 minutes",
                    "Top chatters", "Stream totals"]:
        assert contains(at, section), section
    assert len(at.get("vega_lite_chart")) == 2, "chatters chart and toxicity chart"
    highlights = at.dataframe[0].value
    assert list(highlights.columns) == ["Time in stream", "Trigger token", "Strength", "Real clip", "Clip"]
    assert highlights["Time in stream"].str.match(r"^\d+:\d\d:\d\d$").all()
    clips = highlights["Clip"]
    assert clips.notna().all() and (clips[highlights["Real clip"] == "No"] == "—").all()
    assert clips[highlights["Real clip"] == "Yes"].str.startswith("https://").all()
    assert no_data_count(at) == 0

    # Every stream of the sample data renders.
    for index in range(1, 3):
        at.selectbox[0].set_value(index).run()
        assert not at.exception


def test_structures_sample(sample_database):
    at = run(STRUCTURES, data.SAMPLE)
    assert at.title[0].value == "Probabilistic structures"
    assert [h.value for h in at.header] == ["Bloom filter", "HyperLogLog", "Count-Min Sketch", "MinHash LSH"]
    assert len(at.dataframe) == 4, "one runs table per structure"
    # bloom: FPR + memory; the other three: error + memory + time
    charts = [json.loads(c.proto.spec) for c in at.get("vega_lite_chart")]
    assert len(charts) == 2 + 3 * 3

    # Bars on a log scale need a positive baseline, or they are not drawn.
    bar_layers = [layer for chart in charts for layer in chart.get("layer", [])
                  if layer.get("mark", {}).get("type") == "bar"]
    assert len(bar_layers) == 1 + 3 * 2, "bloom memory + memory and time for the others"
    for layer in bar_layers:
        assert layer["encoding"]["y"]["scale"]["type"] == "log"
        assert layer["encoding"]["y2"]["field"] == "base"
        assert layer["encoding"]["y"]["scale"]["domain"][0] > 0

    # The error chart is titled with the run's error metric.
    error_titles = {c["encoding"]["y"]["title"] for c in charts
                    if c.get("title") == "Error by parameter"}
    assert error_titles == {"Mean relative error", "Recall"}
    assert no_data_count(at) == 0


# ---------- empty database ----------

@pytest.fixture()
def empty_database(monkeypatch):
    name = f"dashboard_test_{uuid.uuid4().hex[:8]}"
    monkeypatch.setenv("MONGODB_DATABASE", name)
    client = MongoClient(URI, serverSelectionTimeoutMS=3000)
    try:
        client.admin.command("ping")
    except Exception:
        pytest.skip(f"MongoDB not reachable at {URI}")
    yield name
    client.drop_database(name)
    assert name not in client.list_database_names()


@pytest.mark.parametrize("mode", [data.REAL, data.SAMPLE])
def test_overview_empty(empty_database, mode):
    at = run(APP, mode)
    assert len(at.metric) == 4
    assert no_data_count(at) == 2, "live channels and alerts"
    assert contains(at, "BotRiskStreaming")


def test_default_mode_is_sample_when_empty(empty_database):
    at = run(APP)
    assert at.session_state["data_mode"] == data.SAMPLE


def test_channel_report_empty(empty_database):
    at = run(CHANNEL_REPORT)
    assert no_data_count(at) == 1
    assert contains(at, "StreamReportsJob")
    assert len(at.selectbox) == 0


def test_structures_empty(empty_database):
    at = run(STRUCTURES)
    assert no_data_count(at) == 1
    assert contains(at, "pds_benchmarks")


def test_partial_data(empty_database):
    """A stream report without bot risk, toxicity or highlight documents still renders."""
    db = MongoClient(URI)[empty_database]
    sample = MongoClient(URI)[DATABASE]["stream_reports"].find_one({"source": "fake"}, {"_id": 0})
    if sample is None:
        pytest.skip("no sample data")
    for field in ["highlights", "top_chatters", "suspicious_periods", "toxicity_peak"]:
        sample.pop(field)
    sample.pop("source")
    db["stream_reports"].insert_one(sample)
    db["pds_benchmarks"].insert_one({"structure": "hll", "error": 0.01})

    at = run(CHANNEL_REPORT, data.REAL)
    assert no_data_count(at) == 4, "chart, highlights, toxicity, top chatters"
    at = run(STRUCTURES, data.REAL)
    assert [h.value for h in at.header] == ["HyperLogLog"]


def test_toxic_share_skips_small_windows(empty_database):
    """The live table shows the newest toxicity window with enough messages, or "–" if none has."""
    from datetime import timedelta

    db = MongoClient(URI)[empty_database]
    minute = data.now().replace(second=0, microsecond=0) - timedelta(minutes=2)
    for channel in ["busy", "quiet"]:
        db["bot_risk"].insert_one({
            "channel": channel, "category": "Just Chatting", "window_start": minute,
            "window_end": minute + timedelta(minutes=1), "viewers": 1000, "messages": 60,
            "chatters_hll": 20, "chatters_per_1k": 20.0, "baseline_low": 10, "baseline_high": 30,
            "risk_level": "low"})

    def toxicity(channel, minutes_ago, messages, share):
        start = minute - timedelta(minutes=minutes_ago)
        db["toxicity"].insert_one({
            "channel": channel, "window_start": start, "window_end": start + timedelta(minutes=5),
            "messages": messages, "toxic_messages": round(messages * share), "toxic_share": share,
            "alert": False})

    small = app_constant("TOXICITY_MIN_MESSAGES") - 1
    toxicity("busy", 0, small, 0.0)      # just started: too few messages
    toxicity("busy", 5, 200, 0.12)       # the previous window is shown
    toxicity("quiet", 0, small, 0.5)     # no window with enough messages

    at = run(APP, data.REAL)
    live = at.dataframe[0].value.set_index("Channel")
    assert live.loc["busy", "Toxic share"] == "12.0%"
    assert live.loc["quiet", "Toxic share"] == "–"


def app_constant(name):
    """A constant of app.py, read from its source (importing app.py would run the page)."""
    for line in APP.read_text(encoding="utf-8").splitlines():
        if line.startswith(f"{name} ="):
            return int(line.split("=")[1].split("#")[0])
    raise KeyError(name)


# ---------- MongoDB down ----------

@pytest.mark.parametrize("page", [APP, CHANNEL_REPORT, STRUCTURES])
def test_mongo_unreachable(monkeypatch, page):
    monkeypatch.setenv("MONGODB_URI", "mongodb://localhost:1")
    at = run(page)
    assert any("MongoDB is not reachable" in w.value for w in at.warning)
