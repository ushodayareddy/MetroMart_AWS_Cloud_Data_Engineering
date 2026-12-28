"""Bridge the five published quality rows to operations and check this fixed fixture."""
import csv
import json
import sys
from decimal import Decimal
from pathlib import Path

def bridge():
    with open("outputs/quality/quality_summary.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    path = Path("logs/run_log.csv")
    if path.exists():
        with path.open(newline="") as f:
            existing = list(csv.DictReader(f))
    else:
        existing = []
    records = {(r["source"], r["run_id"]):r for r in existing}
    for row in rows:
        if row["status"] != "PASS":
            raise ValueError(row)
        d = dict(source=row["dataset"], run_id=row["run_id"], start_time=row["started_at"],
                 end_time=row["ended_at"], latest_event=row["max_event_time_utc"],
                 input_count=row["source_rows"], output_count=row["accepted"],
                 rejected_count=row["rejected"], duplicate_count=row["duplicate_rows"],
                 status="SUCCESS", error_summary="")
        records[d["source"],d["run_id"]] = d
    tmp = path.with_suffix(".tmp")
    with tmp.open("w",newline="") as f:
        w = csv.DictWriter(f,fieldnames=list(d))
        w.writeheader()
        w.writerows(records.values())
    tmp.replace(path)
    print("Source metrics exported",len(rows))

def check():
    catalog = json.loads(Path("outputs/analytics/catalog.json").read_text())
    k = catalog["kpis"]
    print(k)
    if catalog["missing"] or catalog["mode"]!="curated":
        raise ValueError("Missing operational reports or wrong analytics mode")
    expected = dict(orders=28000,customers=5000,unpaid=1010,unmatched=10,mismatches=20,missing=8000)
    if any(k[key]!=v for key,v in expected.items()) or Decimal(k["net_sales"])!=Decimal("96814869"):
        raise ValueError("Baseline reconciliation failed")
    with open("outputs/monitoring/monitoring_metrics.csv") as f:
        metrics = {r["metric"]:r["value"] for r in csv.DictReader(f)}
    if float(metrics["RejectedRecords"]) != 0 or float(metrics["StreamEvents"])!=6000:
        raise ValueError("Monitoring mismatch")
    print("Curated baseline reconciled")

if __name__=="__main__":
    {"bridge":bridge,"check":check}[sys.argv[1]]()
