"""Read-only CloudWatch simulation. No AWS calls or dependency on curated data."""

import pandas as pd
import streamlit as st

from src.catalog import ROOT

FOLDER = ROOT / "outputs/monitoring"
KPIS = {
    "SuccessRate": ("Recovery success · TEST METRIC", "Percent", ",.2f", "%"),
    "StreamEvents": ("Stream events", "Count", ",.0f", ""),
    "LatencyBreaches": ("Latency breaches", "Count", ",.0f", ""),
    "StreamFreshness": ("Stream age", "Hours", ",.2f", " h"),
}


def load(filename, columns):
    try:
        rows = pd.read_csv(FOLDER / filename, usecols=columns, dtype=str, keep_default_na=False)
    except FileNotFoundError:
        st.info(f"Waiting for outputs/monitoring/{filename}")
        return None
    except (OSError, ValueError):
        st.warning(f"Cannot read {filename}. Check the CSV headers and encoding.")
        return None
    rows = rows[columns].apply(lambda column: column.str.strip())
    valid = rows.ne("").all(axis=1)
    rows["timestamp"] = pd.to_datetime(rows.timestamp, utc=True, errors="coerce", format="ISO8601")
    valid &= rows.timestamp.notna()
    if not valid.all():
        st.warning(f"Skipped incomplete or undated rows in {filename}.")
    return rows[valid].sort_values("timestamp", ascending=False, kind="stable")


def show_metrics():
    rows = load("monitoring_metrics.csv", ["metric", "value", "unit", "timestamp"])
    if rows is None:
        return
    if rows.empty:
        st.info("No monitoring samples available.")
        return
    latest = rows.drop_duplicates("metric").copy()
    latest["value"] = pd.to_numeric(latest.value, errors="coerce")
    valid = latest.value.ge(0) & latest.value.lt(float("inf"))
    valid &= latest.unit.ne("Count") | latest.value.mod(1).eq(0)
    valid &= latest.unit.ne("Percent") | latest.value.le(100)
    for name, (_, unit, _, _) in KPIS.items():
        valid &= latest.metric.ne(name) | latest.unit.eq(unit)
    if not valid.all():
        st.warning("Invalid values or units in monitoring_metrics.csv. Affected metrics are unavailable.")
    latest = latest[valid]
    values = latest.set_index("metric").value.to_dict()
    for column, (name, (label, _, spec, suffix)) in zip(st.columns(4), KPIS.items()):
        column.metric(label, format(values[name], spec) + suffix if name in values else "Unavailable")
    with st.expander("Latest samples by metric · UTC"):
        latest["metric"] = latest.metric.replace({"SuccessRate": "Recovery success · TEST METRIC"})
        st.dataframe(latest, hide_index=True)


def show():
    st.subheader("CloudWatch simulation")
    st.caption("Global monitoring · Failures are intentionally injected. Recovery success is a TEST METRIC. "
               "Skipped runs are excluded. Times are UTC.")
    show_metrics()
    st.subheader("Operational alerts")
    alerts = load("cloudwatch_alerts.csv", ["alarm_name", "severity", "message", "timestamp"])
    if alerts is None:
        return
    if alerts.empty:
        st.info("No alerts with valid timestamps in this export.")
        return
    for field in ("alarm_name", "severity", "message"):
        alerts[field] = alerts[field].str.replace(r"\S+@\S+", "[redacted]", regex=True)
    alerts["alarm_name"] = alerts.alarm_name.replace(
        {"LowRecoverySuccessRate": "LowRecoverySuccessRate · TEST METRIC"})
    st.dataframe(alerts, hide_index=True, width="stretch")
