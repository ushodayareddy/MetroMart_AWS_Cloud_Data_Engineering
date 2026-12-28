# MetroMart team run

Run from the repository root in an activated virtual environment with the team dependencies and Java 21. Run one writer at a time. Keep the fixture inputs unchanged. Stop on any failure.

```bash
python -m pytest -q
python src/orchestrator.py --mode full
python src/orchestrator.py --mode full
python -m streamlit run dashboard/app.py
```

Select Curated Parquet. Capture both summaries, the Spark replay log showing zero new lines, and the six dashboard tabs. Inspect outputs/analytics/catalog.json and outputs/reconciliation/summary.csv. The default orchestrator mode remains core.

Raw landing is shared by filename and verified SHA-256. PySpark publishes seven Parquet datasets. The separate SQLite exercise updates changed event windows. PySpark rebuilds the published snapshot on replay while reusing its stream checkpoint. Run this on the supplied baseline only. Acceptance uses its known totals.

logs/run_log.csv contains five source rows per successful publication. The parent pipeline status and failures are in logs/orchestration_run_log.csv and logs/orchestration_stage_log.csv. Published quality counts include stream payloads once. Do not add the event audit records to the 88,000 total. The monitoring recovery percentage includes failed test runs.

## Independent local verification of uploaded snapshots

Inputs were integration 0f946d3, Shreya 99c88bf and Jyosthna 6f2722a. Linux, Python 3.12, Spark 4.0.1, Java 21 and DuckDB 2.0.1. No live AWS calls. The local dashboard reads projected columns from local Parquet. AWS analyst access would require publishing separate approved data under data/curated/approved/ as described in security/security_design.md.

| Check | First full run | Replay |
|---|---:|---:|
| Run | PIPE_6ad505d31e4e | PIPE_760aaa184f49 |
| Successful stages | 13 | 13 |
| Seconds | 28.1046 | 28.675 |
| New stream lines | 6000 | 0 |
| Unique orders | 28000 | 28000 |
| Net sales | 96814869.00 | 96814869.00 |

Raw files were pre-landed. Both runs verified every order against the original inputs, including the two late events in the event audit. The curated dashboard opened in Streamlit AppTest. The test suite covers schema changes, malformed records, permissions and rollback. The separate orders recovery script demonstrates interruption after landing. No live infrastructure outage was simulated.
