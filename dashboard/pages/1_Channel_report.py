"""Channel report: one finished stream, from the stream_reports batch job."""

import sys
from datetime import timedelta
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import data  # noqa: E402

mode = data.page_setup("Channel report", "📺")
st.title("Channel report")
st.caption("One finished stream: bot risk, chat activity, toxicity and highlights. "
           "Times are shown as time in stream (h:mm:ss).")

reports = data.find(mode, "stream_reports", sort=[("started_at", -1)])
if not reports:
    data.no_data("stream_reports")
    st.stop()


def label(report):
    return f"{report['channel']} · {report['started_at']:%Y-%m-%d} · {report['stream_id']}"


choice = st.selectbox("Stream", range(len(reports)), format_func=lambda i: label(reports[i]))
report = reports[choice]
channel, stream_id = report["channel"], report["stream_id"]
started_at, ended_at = report["started_at"], report["ended_at"]
in_stream = {"channel": channel, "window_start": {"$gte": started_at, "$lt": ended_at}}

bot_risk = data.find_df(mode, "bot_risk", in_stream, sort=[("window_start", 1)])
toxicity = data.find_df(mode, "toxicity", in_stream, sort=[("window_start", 1)])
highlight_docs = data.find_df(mode, "highlights", {"stream_id": stream_id}, sort=[("offset_s", 1)])


def minutes_in_stream(times):
    return (times - started_at).dt.total_seconds() / 60


# ---------- cards ----------

periods = report.get("suspicious_periods") or []
report_highlights = report.get("highlights") or []
matched = sum(1 for h in report_highlights if h.get("matched_clip"))
peak = report.get("toxicity_peak") or {}

c1, c2, c3, c4 = st.columns(4)
data.card(c1, "Bot risk", data.risk_label(report.get("bot_risk_level")),
          f"{len(periods)} suspicious period{'s' if len(periods) != 1 else ''}")
if bot_risk.empty:
    data.card(c2, "Avg chatters per 1K", "–", "no bot risk windows for this stream")
else:
    data.card(c2, "Avg chatters per 1K", f"{bot_risk['chatters_per_1k'].mean():.1f}",
              f"normal range {bot_risk['baseline_low'].median():.0f}–"
              f"{bot_risk['baseline_high'].median():.0f}")
data.card(c3, "Toxic share", data.pct(report.get("toxic_share")),
          f"peak {data.pct(peak.get('toxic_share'))} at {data.hms(peak.get('offset_s'))}"
          if peak else "no peak recorded")
data.card(c4, "Highlights", str(len(report_highlights)),
          f"{matched} matched a clip · precision {data.pct(report.get('highlight_precision'), 0)} · "
          f"recall {data.pct(report.get('highlight_recall'), 0)}")


# ---------- chatters per 1K chart ----------

st.subheader("Chatters per 1K viewers")
if bot_risk.empty:
    data.no_data("bot_risk")
else:
    chart_data = bot_risk.assign(minute=minutes_in_stream(bot_risk["window_start"]))
    # Whole minutes, about 10 ticks
    x = alt.X("minute:Q", title="Minutes into stream",
              axis=alt.Axis(format="d", tickMinStep=1, tickCount=10))
    layers = [
        alt.Chart(chart_data).mark_area(opacity=0.18, color=data.ACCENT)
        .encode(x=x, y="baseline_low:Q", y2="baseline_high:Q"),
    ]
    if periods:
        shaded = pd.DataFrame({
            "start": [p["start_offset_s"] / 60 for p in periods],
            "end": [p["end_offset_s"] / 60 for p in periods],
            "reason": [p.get("reason", "") for p in periods],
        })
        layers.append(alt.Chart(shaded).mark_rect(opacity=0.25, color=data.RED)
                      .encode(x="start:Q", x2="end:Q", tooltip=["reason:N"]))
    layers.append(
        alt.Chart(chart_data).mark_line(color=data.TEXT, strokeWidth=1.6)
        .encode(x=x, y=alt.Y("chatters_per_1k:Q", title="Chatters per 1K"),
                tooltip=[alt.Tooltip("minute:Q", title="Minute", format=".0f"),
                         alt.Tooltip("chatters_per_1k:Q", title="Chatters per 1K", format=".1f"),
                         alt.Tooltip("viewers:Q", title="Viewers", format=","),
                         alt.Tooltip("risk_level:N", title="Risk")]))
    st.altair_chart(alt.layer(*layers).properties(height=300), width="stretch")
    st.caption("Shaded purple band: normal range for this category and channel size. "
               "Red: suspicious periods.")


# ---------- highlights ----------

st.subheader("Highlights")
if highlight_docs.empty and not report_highlights:
    data.no_data("highlights")
else:
    source = highlight_docs if not highlight_docs.empty else pd.DataFrame(report_highlights)
    if "clip_url" not in source:
        source["clip_url"] = None
    table = pd.DataFrame({
        "Time in stream": source["offset_s"].map(data.hms),
        "Trigger token": source["trigger_token"],
        "Strength": source["strength"].map(data.risk_label),
        "Real clip": source["matched_clip"].map(lambda m: "Yes" if m else "No"),
        "Clip": source["clip_url"].map(lambda url: url if isinstance(url, str) and url else "—"),
    })
    # A URL is shown as its clip id; a missing clip stays "—".
    st.dataframe(table, hide_index=True, width="stretch",
                 column_config={"Clip": st.column_config.LinkColumn(
                     "Clip", display_text=r"^https?://.*/([^/?#]+)/?$")})


# ---------- toxicity ----------

st.subheader("Toxicity per 5 minutes")
if toxicity.empty:
    data.no_data("toxicity")
else:
    bars = toxicity.assign(
        minute=minutes_in_stream(toxicity["window_start"]),
        time=toxicity["window_start"].map(lambda t: data.hms((t - started_at).total_seconds())),
        status=toxicity["alert"].map(lambda a: "Alert" if a else "Normal"),
    )
    chart = alt.Chart(bars).mark_bar().encode(
        x=alt.X("time:O", title="Time in stream", sort=alt.SortField("minute")),
        y=alt.Y("toxic_share:Q", title="Toxic share", axis=alt.Axis(format="%")),
        color=alt.Color("status:N", title=None,
                        scale=alt.Scale(domain=["Normal", "Alert"], range=[data.ACCENT, data.ORANGE])),
        tooltip=[alt.Tooltip("time:O", title="Time in stream"),
                 alt.Tooltip("toxic_share:Q", title="Toxic share", format=".1%"),
                 alt.Tooltip("toxic_messages:Q", title="Toxic messages"),
                 alt.Tooltip("messages:Q", title="Messages")],
    ).properties(height=260)
    st.altair_chart(chart, width="stretch")


# ---------- top chatters and totals ----------

left, right = st.columns([3, 2])
with left:
    st.subheader("Top chatters")
    top = report.get("top_chatters") or []
    if not top:
        top = data.find(mode, "top_chatters", {"stream_id": stream_id}, sort=[("rank", 1)])
    if not top:
        st.info("**No data yet.** Top chatters are written by the stream reports batch job "
                "(StreamReportsJob) into `stream_reports`.")
    else:
        st.dataframe(pd.DataFrame({
            "Rank": range(1, len(top) + 1),
            "User": [t.get("username") for t in top],
            "Messages (estimate)": [t.get("messages_est") for t in top],
            "Label": [str(t.get("label", "")).capitalize() for t in top],
        }), hide_index=True, width="stretch",
            column_config={"Messages (estimate)": st.column_config.NumberColumn(format="%d")})

with right:
    st.subheader("Stream totals")
    t1, t2 = st.columns(2)
    data.card(t1, "Messages", data.number(report.get("total_messages")))
    data.card(t2, "Distinct chatters", data.number(report.get("distinct_chatters")))
    t3, t4 = st.columns(2)
    data.card(t3, "Avg viewers", data.number(report.get("avg_viewers")))
    data.card(t4, "Peak viewers", data.number(report.get("peak_viewers")))
    duration = report.get("duration_s") or (ended_at - started_at).total_seconds()
    data.card(None, "Duration", data.hms(duration),
              f"{started_at:%Y-%m-%d %H:%M} – {ended_at:%H:%M} UTC")
