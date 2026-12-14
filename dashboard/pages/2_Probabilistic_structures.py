"""Probabilistic structures: accuracy, memory and time of each structure against the exact method."""

import sys
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import data  # noqa: E402

STRUCTURES = {
    "bloom": {
        "title": "Bloom filter",
        "explanation": (
            "Answers “have we seen this chatter before?” without storing every username. "
            "It is used to spot first-time chatters during a bot wave. It can say “seen” for a "
            "user it never saw (a false positive), but never the other way round; the target "
            "false positive rate (fpp) sets how much memory it needs."),
    },
    "hll": {
        "title": "HyperLogLog",
        "explanation": (
            "Counts distinct chatters per channel and minute in a few kilobytes, instead of "
            "keeping a set of every user id. The bot risk job divides this count by the viewer "
            "count; rsd is the expected relative error."),
    },
    "cms": {
        "title": "Count-Min Sketch",
        "explanation": (
            "Estimates how many messages each user sends, for the top chatters of a stream, in a "
            "fixed-size table instead of one counter per user. Counts can only be too high, never "
            "too low; eps sets the size of that error."),
    },
    "lsh": {
        "title": "MinHash LSH",
        "explanation": (
            "Finds near-identical messages (copy-paste spam from many accounts) without comparing "
            "every pair of messages. More hash tables find more of the similar pairs (higher "
            "recall) at the cost of memory and time."),
    },
}

mode = data.page_setup("Probabilistic structures", "🧮")
st.title("Probabilistic structures")
st.caption("Each structure trades a small, measured error for much less memory and time than the "
           "exact method. One row per benchmark run.")

runs = data.find_df(mode, "pds_benchmarks", sort=[("run_at", -1)])
if runs.empty:
    data.no_data("pds_benchmarks")
    st.stop()

present = [s for s in STRUCTURES if s in set(runs["structure"])]
others = sorted(set(runs["structure"]) - set(STRUCTURES))
missing = [STRUCTURES[s]["title"] for s in STRUCTURES if s not in present]
if missing:
    st.caption("No runs yet for: " + ", ".join(missing) + ".")


def param_value(value):
    """A parameter for reading: 2719.0 as 2719, at most 6 significant digits for other floats."""
    if isinstance(value, float):
        return str(int(value)) if value.is_integer() else f"{value:.6g}"
    return str(value)


def missing(value):
    return value is None or (isinstance(value, float) and pd.isna(value))


def params_text(params):
    """The parameters a run has; empty ones (e.g. lg_config_k of an approx_count_distinct run) are left out."""
    if not isinstance(params, dict):
        return ""
    return ", ".join(f"{k}={param_value(v)}" for k, v in params.items() if not missing(v))


# Parameters that describe the data a run used, not the structure: left out of the run labels,
# or every window length would get its own bar.
NOT_IN_LABEL = {"window_minutes"}


def params_frame(group):
    return pd.DataFrame([p if isinstance(p, dict) else {} for p in group["params"]], index=group.index)


def main_param(group):
    """The numeric parameter that changes between runs (e.g. fpp, rsd, eps, num_hash_tables)."""
    params = params_frame(group)
    numeric = [c for c in params if pd.api.types.is_numeric_dtype(params[c])]
    varying = [c for c in numeric if params[c].nunique() > 1]
    name = (varying or numeric or [None])[0]
    return name, (params[name] if name else None)


def run_labels(group, param):
    """A label per run from the parameters it really has, e.g. "rsd=0.02" or "rsd=0.05, lg_config_k=9".

    Uses the numeric parameters that differ between runs (a parameter only some runs have counts too).
    A run with none of them is labelled by its first differing text parameter (e.g. its method),
    else by its experiment.
    """
    params = params_frame(group)
    numeric = [c for c in params if pd.api.types.is_numeric_dtype(params[c]) and c not in NOT_IN_LABEL]
    differing = [c for c in numeric
                 if params[c].nunique() > 1 or (params[c].isna().any() and params[c].notna().any())]
    keys = sorted(differing, key=lambda c: c != param) or ([param] if param in numeric else [])
    texts = [c for c in params if c not in numeric and c not in NOT_IN_LABEL
             and params[c].astype(str).nunique() > 1]

    labels = []
    for i in group.index:
        parts = [f"{k}={param_value(params.at[i, k])}" for k in keys if not missing(params.at[i, k])]
        if not parts:
            text = next((params.at[i, c] for c in texts if not missing(params.at[i, c])), None)
            if text is None:
                text = group.at[i, "experiment"] if "experiment" in group else ""
            parts = [str(text)]
        labels.append(", ".join(parts))
    return pd.Series(labels, index=group.index)


def log_scale_if_wide(values):
    values = values[values > 0]
    if len(values) and values.max() / values.min() >= 20:
        return alt.Scale(type="log")
    return alt.Scale(zero=False)


def runs_table(group):
    table = pd.DataFrame({
        "Run at": group["run_at"].map(lambda t: f"{t:%Y-%m-%d %H:%M}" if pd.notna(t) else "–"),
        "Experiment": group.get("experiment"),
        "Parameters": group["params"].map(params_text),
        "Items": group.get("n_items"),
        "Error metric": group.get("error_metric"),
        "Error": group.get("error"),
        "Memory approx": group["memory_bytes_approx"].map(data.human_bytes),
        "Memory exact": group["memory_bytes_exact"].map(data.human_bytes),
        "Time approx (ms)": group.get("time_ms_approx"),
        "Time exact (ms)": group.get("time_ms_exact"),
        "Dataset": group.get("dataset"),
    })
    st.dataframe(table, hide_index=True, width="stretch",
                 column_config={
                     "Items": st.column_config.NumberColumn(format="%d"),
                     "Error": st.column_config.NumberColumn(format="%.5f"),
                     "Time approx (ms)": st.column_config.NumberColumn(format="%d"),
                     "Time exact (ms)": st.column_config.NumberColumn(format="%d"),
                 })


# Axis labels on a log scale: bytes as B/KB/MB/GB, times as ms/s.
BYTES_LABEL = ("datum.value >= 1073741824 ? format(datum.value / 1073741824, '.3~s') + ' GB' : "
               "datum.value >= 1048576 ? format(datum.value / 1048576, '.3~s') + ' MB' : "
               "datum.value >= 1024 ? format(datum.value / 1024, '.3~s') + ' KB' : "
               "format(datum.value, '.3~s') + ' B'")
MS_LABEL = ("datum.value >= 1000 ? format(datum.value / 1000, '.3~s') + ' s' : "
            "format(datum.value, '.3~s') + ' ms'")


def milliseconds(value):
    return f"{value / 1000:,.1f} s" if value >= 1000 else f"{value:,.0f} ms"


def nice_ticks(kind, low, high):
    """Round tick values (1, 10, 100 of B/KB/MB/GB, or of ms) covering low..high."""
    step = 1024 if kind == "bytes" else 1000
    ticks = sorted({m * step ** k for k in range(5) for m in (1, 10, 100)})
    below = [t for t in ticks if t <= low] or [ticks[0]]
    above = [t for t in ticks if t >= high] or [ticks[-1]]
    return [t for t in ticks if below[-1] <= t <= above[0]]


def approx_vs_exact(group, param, values, approx, exact, title, kind):
    """Grouped bars, approximate vs exact, per parameter value, on a log scale.

    A bar on a log scale cannot start at 0, so every bar is drawn from a positive
    baseline (y2) a bit below the smallest value, which is also the bottom of the axis.
    """
    labels = run_labels(group, param)
    # Left to right by the main parameter, runs without it last
    main = values if values is not None else pd.Series(float("nan"), index=group.index)
    by_main = sorted(group.index, key=lambda i: (pd.isna(main[i]), 0 if pd.isna(main[i]) else main[i], labels[i]))
    order = {label: n for n, label in enumerate(dict.fromkeys(labels[i] for i in by_main))}
    rows = []
    for i, row in group.iterrows():
        x = labels[i]
        rows.append({"param": x, "method": "Approximate", "value": row[approx], "order": order[x]})
        rows.append({"param": x, "method": "Exact", "value": row[exact], "order": order[x]})
    bars = pd.DataFrame(rows).groupby(["param", "method"], as_index=False).agg(
        value=("value", "mean"), order=("order", "first"))
    bars = bars[bars["value"] > 0]
    if bars.empty:
        st.caption(f"No {title.lower()} measurements.")
        return

    ticks = nice_ticks(kind, bars["value"].min(), bars["value"].max() * 1.5)
    base, top = ticks[0], ticks[-1]
    bars["base"] = base
    bars["label"] = bars["value"].map(data.human_bytes if kind == "bytes" else milliseconds)
    axis = alt.Axis(values=ticks, labelExpr=BYTES_LABEL if kind == "bytes" else MS_LABEL,
                    title="Memory (log scale)" if kind == "bytes" else "Time (log scale)")

    x = alt.X("param:N", title=None, sort=alt.SortField("order"), axis=alt.Axis(labelAngle=0))
    y = alt.Y("value:Q", scale=alt.Scale(type="log", domain=[base, top]), axis=axis)
    colour = alt.Color("method:N", title=None, legend=alt.Legend(orient="top"),
                       scale=alt.Scale(domain=["Approximate", "Exact"], range=[data.ACCENT, data.MUTED]))
    chart = alt.Chart(bars, title=title).encode(x=x, xOffset=alt.XOffset("method:N", sort=["Approximate", "Exact"]))
    columns = chart.mark_bar().encode(
        y=y, y2="base:Q", color=colour,
        tooltip=[alt.Tooltip("param:N", title="Parameter"), alt.Tooltip("method:N", title="Method"),
                 alt.Tooltip("label:N", title="Value")])
    labels = chart.mark_text(dy=-6, fontSize=10, color=data.TEXT).encode(y=y, text="label:N")
    st.altair_chart((columns + labels).properties(height=280), width="stretch")


def metric_title(group):
    """The y-axis title: the run's error metric, e.g. "False positive rate"."""
    metrics = [m for m in group["error_metric"].dropna().unique()] if "error_metric" in group else []
    if not metrics:
        return "Error"
    return " / ".join(str(m)[:1].upper() + str(m)[1:] for m in metrics)


def error_chart(group, param, values):
    if param is None:
        st.caption("These runs have no numeric parameter to plot against.")
        return
    points = group.assign(param_value=values)
    without = points["param_value"].isna()
    points = points[~without]
    if points.empty:
        st.caption(f"No runs with {param} to plot.")
        return
    encoding = {
        "x": alt.X("param_value:Q", title=param, scale=log_scale_if_wide(points["param_value"])),
        "y": alt.Y("error:Q", title=metric_title(group)),
        "tooltip": [alt.Tooltip("param_value:Q", title=param),
                    alt.Tooltip("error_metric:N", title="Metric"),
                    alt.Tooltip("error:Q", title="Value", format=".5f"),
                    alt.Tooltip("experiment:N", title="Experiment")],
    }
    if "error_metric" in points and points["error_metric"].nunique() > 1:  # one line per metric only when there are several
        # Short axis title: the legend names each metric, and a list of all of them is too long for the axis.
        encoding["y"] = alt.Y("error:Q", title="Error / share")
        encoding["color"] = alt.Color("error_metric:N", title=None, legend=alt.Legend(orient="top"),
                                      scale=alt.Scale(range=[data.ACCENT, data.ORANGE, data.GREEN,
                                                             data.RED, "#60a5fa"]))
    # Only the columns the chart draws: the full run table (nested params, timestamps) can break it.
    plotted = points[["param_value", "error", "error_metric", "experiment"]].reset_index(drop=True)
    chart = (alt.Chart(plotted, title="Error by parameter")
             .mark_line(color=data.ACCENT, point=alt.OverlayMarkDef(color=data.ACCENT, size=50))
             .encode(**encoding).properties(height=260))
    st.altair_chart(chart, width="stretch")
    if without.any():
        others = sorted(set(run_labels(group, param)[without]))
        st.caption(f"Not on this chart (no {param}): " + "; ".join(others) + ".")


def bloom_fpr_chart(group, values):
    points = group.assign(target=values)[["target", "error"]].reset_index(drop=True)
    # Linear from 0, not log: a measured rate of 0 is a real result, and log(0) cannot be drawn.
    scale = alt.Scale(type="linear", zero=True)
    measured = alt.Chart(points).mark_line(point=True, color=data.ACCENT).encode(
        x=alt.X("target:Q", title="Target false positive rate (fpp)", scale=scale),
        y=alt.Y("error:Q", title="Measured false positive rate", scale=scale),
        tooltip=[alt.Tooltip("target:Q", title="Target"), alt.Tooltip("error:Q", title="Measured", format=".5f")],
    )
    ideal = alt.Chart(points).mark_line(strokeDash=[4, 4], color=data.MUTED).encode(
        x="target:Q", y="target:Q")
    st.altair_chart((ideal + measured).properties(title="Target vs measured FPR", height=260),
                    width="stretch")
    st.caption("Dashed line: measured equals target.")


def section(structure, group):
    info = STRUCTURES.get(structure, {"title": structure, "explanation": ""})
    st.header(info["title"])
    if info["explanation"]:
        st.write(info["explanation"])
    runs_table(group)

    param, values = main_param(group)
    if structure == "bloom":
        left, right = st.columns(2)
        with left:
            if param:
                bloom_fpr_chart(group, values)
            else:
                st.caption("No fpp parameter in these runs.")
        with right:
            approx_vs_exact(group, param, values, "memory_bytes_approx", "memory_bytes_exact",
                            "Memory: Bloom filter vs exact set", "bytes")
    else:
        error_chart(group, param, values)
        left, right = st.columns(2)
        with left:
            approx_vs_exact(group, param, values, "memory_bytes_approx", "memory_bytes_exact",
                            "Memory: approximate vs exact", "bytes")
        with right:
            approx_vs_exact(group, param, values, "time_ms_approx", "time_ms_exact",
                            "Time: approximate vs exact", "ms")


for column in ["memory_bytes_approx", "memory_bytes_exact", "time_ms_approx", "time_ms_exact", "error"]:
    if column not in runs:
        runs[column] = pd.NA
    runs[column] = pd.to_numeric(runs[column], errors="coerce").fillna(0)
if "params" not in runs:
    runs["params"] = [{}] * len(runs)
if "run_at" not in runs:
    runs["run_at"] = pd.NaT

for structure in present + others:
    section(structure, runs[runs["structure"] == structure].reset_index(drop=True))
