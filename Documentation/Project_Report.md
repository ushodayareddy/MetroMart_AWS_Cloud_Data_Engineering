# MetroMart | Team project report
**Day 07 · 28 December 2026 · Cloud Data Engineering**

## Business outcome

A second delivery of the same inputs changed net sales by ₹0. The team reconciled 25,000 batch orders worth ₹96,214,869 with 3,000 streaming orders worth ₹600,000. The final 28,000 orders totalled ₹96,814,869 after discounts. A replay preserved both figures.

![Local execution flow](Architecture.png)

## Ownership

| Contributor | Missions | Work delivered |
|---|---|---|
| Ushodaya Namala | A, D and integration | Synthetic inputs, raw landing, ledger, recovery, monitoring, orchestration and acceptance checks |
| Jyosthna | B and C | Stream handling, PySpark quality rules, schema contract, compressed Parquet, publication and verification |
| Shreya | E and F | IAM policy simulation, DuckDB registration, SQL reconciliation, Streamlit dashboard and tests |

## How records move

Five CSVs contain 82,000 rows. The stream contributes 3,000 orders and 3,000 payments. The 88,000 business rows comprise 5,000 customers, 28,000 orders, 27,000 payments, 8,000 inventory movements and 20,000 deliveries. The event audit and five-minute windows describe those same events. Adding them to business counts would double-count activity.

1. The orchestrator verifies source hashes. The ledger records the landing key, source, arrival time, row count and processing state. A repeated file reuses the verified raw object.
2. Spark validates field names, types, business keys and values. Invalid records carry reasons into quarantine. Customer email is excluded from the curated dimension. Gross sales equal quantity times unit price. Discount is deducted once per order.
3. The stream uses stable IDs, a 15-minute watermark delay and 24-hour lookback. Two events arrived two hours late. The SQLite exercise refreshes affected hourly aggregates. The Spark job uses a stream checkpoint and rebuilds its published snapshot, including rolling five-minute windows.
4. Publication creates Snappy Parquet files and a five-source quality report. The integration step maps the source counts to the operational run log. DuckDB reads the published files and exposes six reports to Streamlit.

## Operational decisions

| Finding | Follow-up |
|---|---|
| 1,010 unpaid orders | Check outstanding collections and pending payment updates. |
| 10 unmatched payments | Investigate the reference keys before posting receipts. |
| 20 payment amount differences | Compare paid amounts against net order value. |
| 8,000 orders without deliveries | Separate the 3,000 streamed orders from 5,000 batch orders and check fulfilment feeds. |

These are synthetic exceptions. A structurally valid order can have an unpaid balance or no delivery. Zero validation rejects therefore coexists with reconciliation exceptions.

## Controls and limitations

S3, Glue, Kinesis, Athena, Step Functions and CloudWatch are represented by local components. IAM decisions are offline simulations. The [security design](../security/security_design.md) describes the approved publishing boundary. Managed encryption, lifecycle execution, access controls and disaster recovery objectives require separate cloud verification.

Partitioning supports date filtering. Many tiny files increase metadata and read overhead. Compare the CSV and Parquet experiment in the catalog before estimating savings. No cloud bill was measured.

Only one process should publish or recover at a time. The reviewed implementation needs further testing for competing writers, interrupted raw writes and malformed quoted CSV input. The two successful runs establish repeatability for the supplied fixture.
