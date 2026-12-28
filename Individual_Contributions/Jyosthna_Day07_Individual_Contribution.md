# Day 07 – MetroMart AWS Cloud Data Engineering
**Name:** Gunda Jyothsna Sree  
**Role:** Data Ingestion and PySpark Transformation Engineer — Missions B and C  
**Date:** 28 December 2026 | **Branch:** `jyosthna-ingestion-transformation`

## Contribution and implementation
My assigned module covers batch and simulated streaming ingestion, immutable local raw landing with checksums and an ingestion ledger, JSON event ingestion using stable event IDs, UTC event and ingestion timestamps, stream quarantine, durable prefix-verified line checkpoints, a 15-minute watermark and a 24-hour lookback. The module uses PySpark for typed transformations, validation, business-key deduplication, gross and net amount calculations, and removal of customer email from curated data. Typed results are published locally as Snappy-compressed Parquet using the Arrow writer and the team's canonical directory structure. The module also includes five-minute event-time windows, a machine-readable data contract and approved schema-evolution handling. The required quality report is generated at `outputs/quality/quality_summary.csv`.

## Actual Windows execution
I set up the repository on Windows, created my individual Git branch and Python 3.11.9 virtual environment, installed the requirements (including PySpark 4.0.1 and PyArrow 26.0.1), and verified package consistency. I resolved an initial PyPI download timeout by retrying package installation, and restored the original bytes of the stream JSON file after Windows Git line-ending conversion. All six input SHA-256 checks matched the team manifest. I ran the pipeline in local Arrow writer mode and independently verified both executions.

| Dataset | Batch rows | Stream payload rows | Accepted | Rejected | Duplicates | Schema |
|---|---:|---:|---:|---:|---:|---|
| Customers | 5,000 | 0 | 5,000 | 0 | 0 | PASS |
| Orders | 25,000 | 3,000 | 28,000 | 0 | 0 | PASS |
| Payments | 24,000 | 3,000 | 27,000 | 0 | 0 | PASS |
| Inventory | 8,000 | 0 | 8,000 | 0 | 0 | PASS |
| Deliveries | 20,000 | 0 | 20,000 | 0 | 0 | PASS |
| **Total** | **82,000** | **6,000** | **88,000** | **0** | **0** | **PASS** |

The stream contained 6,000 accepted envelopes; these payloads are already included in the 88,000 accepted business records. The first run (`20261228T091854-6149aeab`) ingested 6,000 new stream lines. The replay (`20261228T092459-94b78a99`) had zero new lines, retained all 6,000 accepted envelopes, committed checkpoint line 6,000, and preserved the same independently verified row counts and financial totals. The two late events S3000 and S5000 (each with 7,200 seconds of latency) were retained; no baseline records were rejected or duplicated.

| Financial check | Amount |
|---|---:|
| Gross order value | 97,442,060.00 |
| Discounts | 627,191.00 |
| Net order value | 96,814,869.00 |

Independent verification also confirmed unique business/event keys, Snappy compression, the exclusion of customer email, the five-dataset quality summary and reconciliation exceptions: 10 unmatched payments, 1,010 unpaid orders, 20 payment amount mismatches, and 8,000 orders lacking delivery events. These are business reconciliation findings, not baseline schema rejects.

## Testing and evidence
All 10 automated tests passed on my Windows machine (47.510 seconds). The controlled fixtures were separate from the shared input data. They exercised the accepted `qty` alias, incompatible `mystery_qty` quarantine, late and duplicate stream events, malformed envelopes, stream append/replay, rollback, financial and business-key validation, customer reference validation, payment/inventory validation, and Parquet typing. The invalid-order fixture accepted one valid record and rejected seven invalid or duplicate rows, including nonpositive quantity, invalid timestamps, negative price, missing customer ID, invalid order status, invalid price precision and a duplicate business key. Spark printed Windows native Hadoop and executable discovery warnings, but the tests and independent checks completed successfully. The screenshots in `Screenshots/Jyosthna/` capture the actual Windows execution. The `reference_*` logs are separately labelled development/reference evidence and are not my Windows logs.

## Handoff and scope
The canonical output names and schemas are documented in `Documentation/Jyosthna_Output_Schemas.md`. Generated local Parquet directories include customers, orders, payments, inventory, deliveries, stream_events and event_windows_5min. Run-specific ingestion ledgers and quality JSON are stored under `outputs/quality/jyosthna/`. The implementation is a local AWS-equivalent simulation; no actual cloud deployment or cross-system AWS transaction guarantee is claimed. Usha owns the team-level incremental batch partition orchestration, unified ledger, AWS architecture and recovery integration; Shreya owns analytics/catalog/security. My module is locally executed and tested; final team integration and GitHub review/merge are separate steps.

## Execution commands
```cmd
python -u -m src.run_jyosthna --writer arrow
python -m src.verify_jyosthna
python -W ignore::ResourceWarning -m unittest discover -s tests -p test_data_quality.py -v
```
