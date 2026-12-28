# MetroMart Day 07 – Jyosthna | Mission B and C
## Setup using Usha's shared repository
Clone the repository and switch to your personal branch. Copy the **contents** of the aligned contribution into the clone, preserving root-relative paths. Do not overwrite the team's original data/input files, input_manifest.json, shared generator, requirements.txt, or a teammate's implementation.
```cmd
git clone https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering.git
cd MetroMart_AWS_Cloud_Data_Engineering
git switch -c jyosthna-ingestion-transformation
py -3.11 -m venv venv
venv\Scripts\activate
python --version
java -version
python -m pip install -r requirements.txt
```
If branch already exists, switch to it instead of creating it again. Usha requests Python 3.11 and Java 21. Some team-wide dependencies may be incompatible or unnecessary for this module; report any installation error to the team before changing shared requirements. The B/C module needs PySpark 4.0.1 and PyArrow. Reference tests used Python 3.12, JDK 21 and PySpark 4.0.1; the original implementation was also run on Windows; this corrected version needs fresh Windows validation.

After copying the aligned overlay, run from repository root, not src:
```cmd
python -m src.run_jyosthna --writer arrow
python -m src.verify_jyosthna
python -W ignore::ResourceWarning -m unittest discover -s tests -p test_data_quality.py -v
```
Repeat the first command to verify checkpoint reuse and no double counting. Arrow writes typed Spark-processed rows as compressed Snappy Parquet using bounded per-partition buffers. The local Windows writer avoids Hadoop native file-write problems; use `--writer spark` for native Spark output on compatible systems. No AWS credentials or calls are needed. The baseline verifier expects the exact original team inputs; append scenarios are tested with controlled fixtures.

## Team integration: required canonical output folders
```
data/curated/orders/           order_id, customer_id, product_id, channel, order_timestamp, quantity, unit_price, discount,
                               order_status, gross_amount, net_amount, event_date
data/curated/payments/         payment_id, order_id, payment_timestamp, payment_amount, payment_status, payment_method, event_date
data/curated/customers/        customer_id, city, customer_segment (NO email)
data/curated/inventory/        event_id, product_id, event_timestamp, location_id, stock_change, event_type, event_date
data/curated/deliveries/       event_id, order_id, event_timestamp, delivery_status, location_id, event_date
data/curated/stream_events/    event_id, event_type, event_time, ingestion_time, latency_seconds, late, event_date, order_id, payload_json
data/curated/event_windows_5min/  window_start, window_end, order_event_count, payment_event_count
data/quarantine/jyosthna/<run_id>/  JSON rejected records with source/line/reasons and privacy-safe raw evidence
outputs/quality/quality_summary.csv  five business datasets, run ID, source/accepted/rejected/duplicate counts, reject %, schema status,
                                      latest event time UTC (when applicable), start/end/status
```
File schemas: IDs, channel/status/segment/city are strings; quantity and stock_change are integers; unit_price, discount and payment_amount Decimal(18,2); gross_amount and net_amount Decimal(30,2); timestamps are UTC; event_date is a daily Hive partition. Customer email is not present in curated data. DuckDB may scan `data/curated/orders/**/*.parquet` with hive_partitioning=true; use the exact canonical dataset names above. Per-run JSON quality summary includes separate stream envelope metrics (do not sum envelopes again into business-row totals).

## Raw, ledger, checkpoint, and publish contract
- Batch input bytes must match config/input_manifest.json; the stream must match the original manifest prefix and any committed checkpoint prefix, with additional complete lines allowed. Git attributes preserve input bytes across operating systems. Immutable raw byte copies are landed under data/raw/source=NAME/ingest_date=DATE/SHA256/FILENAME. A repeated identical arrival reuses the same copy. A same-directory temporary file is fsynced and atomically hard-linked to its immutable final path; interrupted temporary files are ignored. This requires a local filesystem supporting hard links (for example NTFS or ext4). No source data regenerated.
- Mission B ledger is maintained separately: outputs/quality/jyosthna/<run_id>/ingestion_ledger.json with source, key, SHA-256, original landing/observation times, byte count and disposition. Usha owns the unified ingestion ledger/index and should coordinate the handoff rather than replacing the separate ledger.
- The stream preserves event ID, event/ingestion time and all contract-approved payload fields in payload_json; undeclared keys are rejected and raw stream rejection evidence is redacted. Exact JSON decimal numbers are preserved without binary float conversion. Unterminated final NDJSON lines are deferred until the LF arrives. Event ID duplicates/conflicting payloads and malformed/invalid/unknown events are quarantined. A valid ID's fingerprint is reserved even if the event is beyond the lookback. Fifteen-minute watermark, 24-hour lookback per Input_Guide.md; late IDs S3000 and S5000 retained in baseline. An append only resumes when the previously consumed prefix hash matches; checkpoint committed after successful publication.
- Checkpoint: checkpoints/jyosthna_stream_checkpoint.json. Authoritative commit marker and accepted/rejected envelope state. Version 2 securely rebuilds an old checkpoint's accepted/rejected state from the verified consumed prefix, and records seen fingerprints and lossless payloads. Canonical folders are replaced together via a single-writer journal with backup and rollback; a cooperative process lock at checkpoints/.jyosthna_pipeline.lock spans runs, landing, publication, recovery and independent verification. A second process receives a retryable busy error. Consumers must schedule reads outside active publication; cooperating readers can use repository_lock. A journal absence check alone is not an atomic reader lock. If interrupted before checkpoint commit, next run rolls canonical publication back. Outputs/jyosthna_generations/<run_id>/ holds immutable staged generations for local evidence; do NOT use a recursive glob over all generations. Cross-directory publication is not an ACID database transaction; orchestrator must prevent concurrent writers/readers during publish. Real incremental partition recovery is Usha's responsibility; this local implementation rebuilds the complete snapshot and proves idempotent totals. It reports impacted late event partitions for Usha.
- On a fresh clone, publishing refuses to overwrite existing nonempty canonical outputs without a prior Jyosthna checkpoint. Coordinate before running against a shared integrated workspace. The script does not replace another teammate's original data.

## Transform rules
- CSV string staging, canonical names, approved qty → quantity compatibility (schema version 2.0), UTC timestamps, uppercase enums, explicit integer and decimal types. Missing/ambiguous/unapproved new columns quarantine source rows; incompatible schema holds publication and checkpoint. Input source is never rewritten. Temporary failure tests exercise both approved schema evolution and incompatible rename.
- Orders: positive quantities, nonnegative monetary values, discount no more than gross, required customer/product/order IDs; accepted customer reference required. No product master provided. Payments with unmatched orders and unresolved deliveries remain to support reconciliation. Negative inventory OUT stock movement is valid.
- Deterministic deduplication based on business key (orders: order_id; payments: payment_id; events: event_id; customers: customer_id). Latest valid event timestamp wins; digest, source and row position break ties. Losers quarantined with exact duplicate/conflicting key reason. Customer rejection raw records are redacted, including malformed CSV and duplicate losers. Other business raw fields are retained for audit. Stream reject raw payloads are redacted; original evidence is available in immutable raw storage only, which must be access-restricted. Do not commit raw files, checkpoint state, quarantine records or prior unredacted historical reports. Gross=quantity*unit_price; net=gross-discount, applied once.
- Five-minute sliding windows each minute count accepted stream envelopes by event type. Daily UTC partitions avoid tiny hourly partitions for this synthetic dataset. Local Arrow writer preserves types; compressed Snappy Parquet verified using PyArrow.
- Baseline expected: 88,000 raw source rows (82,000 batch + 6,000 stream); 28,000 orders, 27,000 payments, 5,000 customers, 8,000 inventory and 20,000 deliveries. Net 96,814,869.00; two late events; zero bad rows in clean baseline. Duplicate, malformed, schema drift and invalid-record evidence comes from controlled temporary tests.

## Genuine local execution screenshots
1. RAW LANDING lines and checksums.
2. STREAM / LATE EVENTS.
3. CHECKPOINT COMMITTED and repeat with 0 new lines.
4. QUALITY orders and payments transformations.
5. Duplicate tests.
6. BAD RECORD EVIDENCE with reasons.
7. Open outputs/quality/quality_summary.csv.
8. Exact five canonical Parquet folders and independent PASS.
9. Schema compatibility/incompatible schema tests.
Save screenshots under Screenshots/Jyosthna and personal execution logs in Evidence/Jyosthna. Reference logs provided are labelled; they are not personal Windows evidence.

## GitHub and demo
Review git status before staging; add only assigned source, tests, contract, documentation, individual contribution, and actual evidence/screenshots. Do not stage virtual environment, generated raw files, staged generations, checkpoint payload, or another teammate's files. Coordinate with Usha whether to commit final generated Parquet and quality summary or provide them locally. Push personal branch and open PR; never push directly to main. Explain raw→checkpoint→typed Spark transform→quarantine/Parquet→CSV metrics, show actual test output and limitations. AWS deployment, IAM, catalog and analytics are not claimed as completed by Jyosthna.
