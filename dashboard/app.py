"""Overview: what is happening in the tracked channels right now. Refreshes every 10 seconds."""

import html
from datetime import timedelta

import pandas as pd
import streamlit as st

import data

LIVE_MINUTES = 10      # a channel is live if it has a bot_risk window this recent
OPEN_MINUTES = 15      # alerts this recent count as open
ALERT_HOURS = 24       # how far back the alerts list goes
TOXICITY_MINUTES = 15  # toxicity windows older than this are not shown in the live channels table
TOXICITY_MIN_MESSAGES = 20  # a window with fewer messages (e.g. one that just started) is skipped
REFRESH_SECONDS = 10



# ---------- alerts ----------

def bot_risk_alerts(docs):
    """Merge consecutive high-risk minutes of a channel into one alert."""
    alerts = []
    docs = sorted(docs, key=lambda d: (d["channel"], d["window_start"]))
    run = []
    for doc in docs + [None]:
        if run and (doc is None or doc["channel"] != run[-1]["channel"]
                    or doc["window_start"] != run[-1]["window_end"]):
            alerts.append(bot_alert(run))
            run = []
        if doc is not None:
            run.append(doc)
    return alerts


def bot_alert(run):
    first, last = run[0], run[-1]
    lowest = min(d["chatters_per_1k"] for d in run)
    period = (f"at {data.hhmm(first['window_start'])}" if len(run) == 1 else
              f"from {data.hhmm(first['window_start'])} to {data.hhmm(last['window_end'])}")
    text = (f"Only {lowest:.1f} chatters per 1K viewers {period}, while "
            f"{first['baseline_low']:.0f}–{first['baseline_high']:.0f} is normal: "
            f"the viewer count may be inflated by bots.")
    return {"time": last["window_end"], "channel": first["channel"], "source": "Bot risk", "text": text}


def toxicity_alert(doc):
    text = (f"{data.pct(doc['toxic_share'], 0)} of messages were toxic between "
            f"{data.hhmm(doc['window_start'])} and {data.hhmm(doc['window_end'])} "
            f"({data.number(doc['toxic_messages'])} of {data.number(doc['messages'])}).")
    return {"time": doc["window_end"], "channel": doc["channel"], "source": "Toxicity", "text": text}


def spam_alert(doc):
    sample = doc.get("sample_text") or ""
    text = (f"{doc['accounts']} accounts posted near-identical messages such as “{sample}” between "
            f"{data.hhmm(doc['window_start'])} and {data.hhmm(doc['window_end'])} "
            f"({data.pct(doc.get('new_account_share'), 0)} of them new accounts).")
    return {"time": doc["window_end"], "channel": doc["channel"], "source": "Spam", "text": text}


def load_alerts(mode, since):
    high = data.find(mode, "bot_risk", {"risk_level": "high", "window_start": {"$gte": since}})
    toxic = data.find(mode, "toxicity", {"alert": True, "window_end": {"$gte": since}})
    spam = data.find(mode, "spam_clusters", {"kind": "suspicious", "window_end": {"$gte": since}})
    alerts = bot_risk_alerts(high) + [toxicity_alert(d) for d in toxic] + [spam_alert(d) for d in spam]
    return sorted(alerts, key=lambda a: a["time"], reverse=True)


# ---------- live channels ----------

def live_channels(mode, recent):
    """One row per channel with its latest bot_risk window."""
    latest = (recent.sort_values("window_start")
              .groupby("channel", as_index=False).tail(1)
              .set_index("channel"))

    # Only recent windows: an old toxic share would look like the current one.
    # The newest window with enough messages: a window that just started would show 0.0%.
    toxicity = data.find_df(mode, "toxicity",
                            {"channel": {"$in": list(latest.index)},
                             "window_end": {"$gte": data.minutes_ago(TOXICITY_MINUTES)},
                             "messages": {"$gte": TOXICITY_MIN_MESSAGES}},
                            sort=[("window_start", -1)])
    toxic_share = (toxicity.groupby("channel")["toxic_share"].first()
                   if not toxicity.empty else pd.Series(dtype=float))

    highlights = data.find_df(mode, "highlights", {"window_start": {"$gte": data.minutes_ago(60)}})
    highlight_counts = (highlights.groupby("channel").size()
                        if not highlights.empty else pd.Series(dtype=int))

    rows = []
    for channel, doc in latest.iterrows():
        rows.append({
            "Channel": channel,
            "Category": doc.get("category"),
            "Viewers": int(doc["viewers"]),
            "Chatters per 1K": float(doc["chatters_per_1k"]),
            "Normal range": f"{doc['baseline_low']:.0f}–{doc['baseline_high']:.0f}",
            "Bot risk": data.risk_label(doc["risk_level"]),
            "Toxic share": data.pct(toxic_share.get(channel)),
            "Highlights (1 h)": int(highlight_counts.get(channel, 0)),
            "_order": data.RISK_ORDER.get(doc["risk_level"], 3),
        })
    table = pd.DataFrame(rows).sort_values(["_order", "Viewers"], ascending=[True, False])
    return table.drop(columns="_order")


def risk_colour(value):
    colour = {"High": data.RED, "Medium": data.ORANGE, "Low": data.GREEN}.get(value)
    return f"color: {colour}; font-weight: 600" if colour else ""


# ---------- the live part ----------

@st.fragment(run_every=REFRESH_SECONDS)
def live(mode):
    recent = data.find_df(mode, "bot_risk", {"window_start": {"$gte": data.minutes_ago(LIVE_MINUTES)}})
    alerts = load_alerts(mode, data.minutes_ago(ALERT_HOURS * 60))
    open_alerts = [a for a in alerts if a["time"] >= data.minutes_ago(OPEN_MINUTES)]
    highlights_hour = data.find(mode, "highlights", {"window_start": {"$gte": data.minutes_ago(60)}})

    c1, c2, c3, c4 = st.columns(4)
    if recent.empty:
        data.card(c1, "Messages per second", "–", "no live channel")
        data.card(c2, "Distinct chatters", "–", "no live channel")
    else:
        newest = recent[recent["window_start"] == recent["window_start"].max()]
        minute = data.hhmm(newest["window_start"].iloc[0])
        data.card(c1, "Messages per second", f"{newest['messages'].sum() / 60:.1f}",
                  f"in the latest minute ({minute})")
        data.card(c2, "Distinct chatters", data.number(newest["chatters_hll"].sum()),
                  f"latest minute ({minute}) · HyperLogLog estimate, summed per channel")
    data.card(c3, "Open alerts", str(len(open_alerts)),
              f"bot risk, toxicity and spam, last {OPEN_MINUTES} min")
    data.card(c4, "Highlights", str(len(highlights_hour)), "in the last hour")
    st.caption("Bot risk windows are final about 3 minutes after the minute ends (watermark), "
               "so the live numbers lag a few minutes.")

    st.subheader("Live channels")
    if recent.empty and not data.find(mode, "bot_risk", limit=1):
        data.no_data("bot_risk")
    elif recent.empty:
        st.info(f"**No live channels.** No channel had a bot risk window in the last {LIVE_MINUTES} minutes.")
    else:
        table = live_channels(mode, recent)
        # A Styler shows floats with 6 decimals unless told otherwise.
        styled = (table.style.map(risk_colour, subset=["Bot risk"])
                  .format({"Chatters per 1K": "{:.1f}"}))
        st.dataframe(styled, hide_index=True, width="stretch")

    st.subheader("Alerts")
    if not alerts and not any(data.find(mode, name, limit=1)
                              for name in ["bot_risk", "toxicity", "spam_clusters"]):
        st.info("**No data yet.** Alerts come from the bot risk (BotRiskStreaming), toxicity "
                "(ToxicityStreamingJob) and spam clusters (SpamClustersStreaming) jobs.")
    elif not alerts:
        st.info(f"**No alerts in the last {ALERT_HOURS} hours.** Alerts come from the bot risk "
                f"(BotRiskStreaming), toxicity (ToxicityStreamingJob) and spam clusters "
                f"(SpamClustersStreaming) jobs.")
    else:
        st.caption(f"Last {ALERT_HOURS} hours, newest first. {len(alerts)} in total.")
        for alert in alerts[:50]:
            is_open = alert["time"] >= data.minutes_ago(OPEN_MINUTES)
            badge = " · open" if is_open else ""
            st.markdown(
                f'<div class="alert-line"><span class="when">{data.hhmm(alert["time"])} · '
                f'{alert["source"]}{badge}</span><b>{html.escape(alert["channel"])}</b>: '
                f'{html.escape(alert["text"])}</div>',
                unsafe_allow_html=True)


def overview():
    mode = data.page_setup("Overview", "📡")
    st.title("Overview")
    st.caption(f"Live view of the tracked channels. Refreshes every {REFRESH_SECONDS} seconds. "
               f"Times in UTC.")
    live(mode)


# app.py is the entry point: it names the pages in the sidebar and runs the selected one.
st.navigation([
    st.Page(overview, title="Overview", icon="📡", default=True),
    st.Page("pages/1_Channel_report.py", title="Channel report", icon="📺"),
    st.Page("pages/2_Probabilistic_structures.py", title="Probabilistic structures", icon="🧮"),
]).run()
