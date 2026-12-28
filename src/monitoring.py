from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import sqlite3
import json

ROOT = Path(__file__).resolve().parents[1]

LOGS = ROOT / "logs"
EVIDENCE = ROOT / "Evidence/Ushodaya"
OUTPUT = ROOT / "outputs/monitoring"

OUTPUT.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)

NOW = datetime.now(timezone.utc)

alerts = []
metrics = []


def add_metric(name, value, unit):
    metrics.append({
        "metric": name,
        "value": value,
        "unit": unit,
        "timestamp": NOW.isoformat()
    })


def add_alert(name, severity, message):
    alerts.append({
        "alarm_name": name,
        "severity": severity,
        "message": message,
        "timestamp": NOW.isoformat()
    })


print("=" * 72)
print("METROMART - CLOUDWATCH MONITORING SIMULATION")
print("=" * 72)

# Recovery execution monitoring

runs = pd.read_csv(LOGS / "recovery_run_log.csv")

total_runs = len(runs)
failed = int((runs.status == "FAILED").sum())
successful = int((runs.status == "SUCCESS").sum())
skipped = int((runs.status == "SKIPPED").sum())

attempts = successful + failed

success_rate = (
    round(successful / attempts * 100, 2)
    if attempts else None
)

average_duration = round(
    float(runs["duration_seconds"].mean()), 4
)

add_metric("RecoveryRuns", total_runs, "Count")
add_metric("FailedRuns", failed, "Count")
add_metric("SuccessfulRuns", successful, "Count")
add_metric("SkippedRuns", skipped, "Count")
add_metric("SuccessRate", success_rate, "Percent")
add_metric("AverageDuration", average_duration, "Seconds")

print("\n1. EXECUTION MONITORING")
print("-" * 72)
print("Total Recovery Runs :", total_runs)
print("Successful Runs     :", successful)
print("Failed Runs         :", failed)
print("Skipped Runs        :", skipped)
print("Success Rate        :", success_rate, "%")
print("Average Duration    :", average_duration, "seconds")

if failed > 0:
    add_alert(
        "HistoricalExecutionFailure",
        "CRITICAL",
        f"{failed} failed recovery test executions recorded"
    )

if success_rate is not None and success_rate < 95:
    add_alert(
        "LowRecoverySuccessRate",
        "WARNING",
        f"Recovery test success rate is {success_rate}%"
    )

# Raw ingestion monitoring

ledger = pd.read_csv(LOGS / "ingestion_ledger.csv")

history = pd.read_csv(LOGS / "arrival_history.csv")

raw_records = int(ledger["record_count"].sum())
raw_files = len(ledger)

duplicates = int(
    (history["status"] == "DUPLICATE_SKIPPED").sum()
)

add_metric("RawRecords", raw_records, "Count")
add_metric("RawFiles", raw_files, "Count")
add_metric("DuplicateFilesSkipped", duplicates, "Count")

print("\n2. RAW INGESTION MONITORING")
print("-" * 72)
print("Raw Files           :", raw_files)
print("Raw Records         :", f"{raw_records:,}")
print("Duplicates Skipped  :", duplicates)

# Streaming monitoring

database = ROOT / "checkpoints/incremental.db"

if not database.exists():
    raise FileNotFoundError(database)

conn = sqlite3.connect(database)

events = pd.read_sql_query("""
    SELECT event_id, event_time,
           ingestion_time, is_late
    FROM events
""", conn)

conn.close()

events["event_time"] = pd.to_datetime(
    events["event_time"], utc=True
)

events["ingestion_time"] = pd.to_datetime(
    events["ingestion_time"], utc=True
)

events["latency_seconds"] = (
    events["ingestion_time"] - events["event_time"]
).dt.total_seconds()

total_events = len(events)
late_events = int(events["is_late"].sum())

avg_latency = round(
    float(events["latency_seconds"].mean()), 2
)

max_latency = float(
    events["latency_seconds"].max()
)

latency_breaches = int(
    (events["latency_seconds"] > 900).sum()
)

add_metric("StreamEvents", total_events, "Count")
add_metric("LateEvents", late_events, "Count")
add_metric("AverageLatency", avg_latency, "Seconds")
add_metric("MaximumLatency", max_latency, "Seconds")
add_metric("LatencyBreaches", latency_breaches, "Count")

print("\n3. STREAMING MONITORING")
print("-" * 72)
print("Total Events        :", total_events)
print("Late Events         :", late_events)
print("Average Latency     :", avg_latency, "seconds")
print("Maximum Latency     :", max_latency, "seconds")
print("Latency Breaches    :", latency_breaches)

if latency_breaches:
    add_alert(
        "HighIngestionLatency",
        "WARNING",
        f"{latency_breaches} events exceeded 15 minutes"
    )

# Data freshness

latest_event = events["event_time"].max()

freshness_hours = round(
    (pd.Timestamp(NOW) - latest_event).total_seconds()
    / 3600, 2
)

add_metric(
    "StreamFreshness",
    freshness_hours,
    "Hours"
)

print("\n4. DATA FRESHNESS MONITORING")
print("-" * 72)
print("Latest Event        :", latest_event)
print("Freshness Age       :", freshness_hours, "hours")

if freshness_hours > 24:
    add_alert(
        "DataFreshnessBreach",
        "WARNING",
        "Synthetic stream event age exceeds 24 hours"
    )

# Data quality monitoring

quality_file = (
    ROOT / "outputs/quality/quality_summary.csv"
)

print("\n5. DATA QUALITY MONITORING")
print("-" * 72)

if quality_file.exists():

    quality = pd.read_csv(quality_file).rename(columns={"source_rows":"input_count","rejected":"rejected_count"})

    required = {"input_count", "rejected_count"}

    if required.issubset(quality.columns):

        inputs = int(quality["input_count"].sum())
        rejects = int(quality["rejected_count"].sum())

        rate = (
            round(rejects / inputs * 100, 2)
            if inputs else None
        )

        print("Input Records       :", inputs)
        print("Rejected Records    :", rejects)
        print("Rejection Rate      :", rate, "%")

        add_metric("RejectedRecords", rejects, "Count")
        add_metric("RejectionRate", rate, "Percent")

        if rate is not None and rate > 5:
            add_alert(
                "HighRejectionRate",
                "CRITICAL",
                f"Rejection rate is {rate}%"
            )
    else:
        print("Quality schema integration pending")

else:
    print("Awaiting transformation quality report")

# Export results

metrics_df = pd.DataFrame(metrics)

alerts_df = pd.DataFrame(
    alerts,
    columns=[
        "alarm_name",
        "severity",
        "message",
        "timestamp"
    ]
)

metrics_df.to_csv(
    OUTPUT / "monitoring_metrics.csv",
    index=False
)

alerts_df.to_csv(
    OUTPUT / "cloudwatch_alerts.csv",
    index=False
)

report = {
    "monitoring_mode": "LOCAL_AWS_SIMULATION",
    "scope": "Recovery tests and synthetic input",
    "generated_at": NOW.isoformat(),
    "metrics": metrics,
    "alerts": alerts,
    "total_alerts": len(alerts)
}

(EVIDENCE / "Monitoring_Report.json").write_text(
    json.dumps(report, indent=2),
    encoding="utf-8"
)

print("\n6. CLOUDWATCH ALERTS")
print("-" * 72)

for alert in alerts:
    print(
        f"[{alert['severity']}] "
        f"{alert['alarm_name']}"
    )
    print(alert["message"])

print("\n" + "=" * 72)
print("MONITORING SUMMARY")
print("=" * 72)
print("Metrics Generated   :", len(metrics))
print("Alerts Generated    :", len(alerts))
print("Monitoring Reports  : EXPORTED")
print("Monitoring Execution: SUCCESS")
print("=" * 72)
