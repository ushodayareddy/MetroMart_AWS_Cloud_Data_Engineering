# MetroMart | Day 07 data lake

MetroMart combines store, website and mobile transactions with payment, inventory and delivery feeds. In two local runs the pipeline produced **28,000 orders and ₹96,814,869.00 in net sales**. Replaying the stream added zero new events.

[Team report](Documentation/Project_Report.md) · [Test results](Documentation/Testing_Report.md) · [AWS design](Documentation/AWS_Data_Lake_Design.md) · [Screenshots](Screenshots/Ushodaya/)

![Batch and stream ingestion, processing, quarantine and analytics](Documentation/Architecture.png)

## Reproduce the result

Use a fresh checkout of the integrated branch, Python 3.11 and Java 21. Run from the repository root on macOS. Use one writer per checkout. A run updates logs and replaces generated snapshots, so keep submitted evidence in Git.

```bash
python3.11 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
java -version
python -m pytest -q
python src/orchestrator.py --mode full
python src/orchestrator.py --mode full
python -m streamlit run dashboard/app.py --server.port 8502
```

Select **Curated Parquet** at [localhost:8502](http://localhost:8502). The default orchestrator mode runs seven core stages. Full mode runs thirteen, including PySpark and analytics. The repository supplies synthetic inputs. The full run rebuilds local checkpoints and Parquet on a fresh clone. No AWS credentials are required.

## Inspect the evidence

| Question | Where to look |
|---|---|
| Did the stream advance twice? | Compare the two Spark stage logs in outputs/orchestration after running locally. See [replay screenshot](Screenshots/Ushodaya/52_Final_Replay_Reconciliation.png). |
| Do totals reconcile? | [Catalog](outputs/analytics/catalog.json) and [payment summary](outputs/reconciliation/summary.csv) |
| What was rejected? | [Source counts](Evidence/Ushodaya/Final_Quality_Summary.csv) and local data/quarantine |
| Which stages ran? | [Stage log](logs/orchestration_stage_log.csv) and [parent runs](logs/orchestration_run_log.csv) |
| What can analysts read? | [Policy design](security/security_design.md) and [offline decisions](Evidence/Shreya/permissions.csv) |

## Scope

The team simulated AWS services locally. The acceptance checks target the supplied fixture. A different dataset needs new control totals. Stream checkpoints detect new lines while Spark republishes a complete snapshot. Run the dashboard after publication finishes. Review concurrency, interrupted writes and malformed CSV handling before wider use.
