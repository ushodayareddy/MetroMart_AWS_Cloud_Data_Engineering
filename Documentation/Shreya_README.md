# Run MetroMart missions E and F

Use Python 3.11 at the repository root. This module does not regenerate input, land files or run teammates' workloads.

```bash
python3.11 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m pytest -q
python -m src.security_validation
python -m src.analytics --mode batch
python -m src.analytics --mode preview
python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8517 --server.headless true --browser.gatherUsageStats false --theme.base light --theme.primaryColor '#087e71' -- --preview
```

Open [Retail operations](http://127.0.0.1:8517/). Stop with Ctrl+C. Select Batch preview first, then Batch + stream preview. Choose WEB and compare 11,319 orders with the unfiltered 28,000. Global measures do not change. Explore rankings in Sales, review discrepancies in Payments and see stock and delivery age together. Operations shows the recovery sample. Governance reruns local decisions. Download names include the source mode.

## Integration contract

Run `python -m src.analytics` for curated mode. Launch the same dashboard command without the final `-- --preview`. Requires data/curated/{orders,payments,customers,inventory,deliveries}/ with recursive Parquet files, including Hive partitions. Required columns are in src/catalog.py FIELDS. Use unique business keys, UTC timestamps, whole units and two-decimal amounts. The supplied contract has one line per order and one discount. A different grain needs a stable line key and discount allocation agreement before loading. No inferred product names, currency or opening balances.

Quality comes from outputs/quality/quality_summary.csv. The reader accepts Jyosthna’s dataset, run_id, source_rows, accepted, rejected, duplicate_rows, max_event_time_utc and ended_at. A PASS row describes data quality. Execution history comes from logs/orchestration_run_log.csv, with run_id, mode, status and end_time. These rows are labeled orchestrator/<mode> to keep pipeline executions separate from dataset quality checks. Without that file the reader also supports a source-level logs/run_log.csv with source and run_id. Use one row per pair. See OPS in src/catalog.py for aliases. Schedule analytics after publication. An active checkpoints/jyosthna_publish_journal.json blocks curated reads. Unavailable inputs leave operational measures blank. Review schema conflicts with producers before running. Inspect outputs/analytics/catalog.json for counts, fields, missing inputs and benchmark. Check the six CSVs under outputs/analytics and outputs/reconciliation plus the reconciliation summary. Preserve prior evidence before a rerun because exports of the same mode are replaced.

Preview reads the checked synthetic files directly into memory. It assumes the supplied unique stream IDs and clean payloads. No checkpointing or production transformations run. Only preview modes read Evidence/Shreya/recovery_sample.csv, the first eight columns from [Ushodaya's recovery log](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/blob/206dc6ea9e404d7e953086f7deba7a5a6b97cd2e/logs/recovery_run_log.csv). This removes raw error text. The preview is intentionally separate from the team's final output. Recreate batch detail with the batch command.

## SQL and dashboard guide

| View | Method and interpretation |
|---|---|
| daily_sales | Sum confirmed quantity times unit price less discount, by UTC day, standardized channel and city. Count distinct orders. Keep unknown cities visible. |
| top_products | Rank separately by net sales and units, descending. Break ties by product ID ascending. The union can have up to twenty rows. |
| reconciliation | Sum successful attempts by order and compare against confirmed order totals with a full outer join. Failed and pending attempts add zero. No success means unpaid. Partial and overpaid count as mismatches. Unknown order IDs are unmatched. Cancelled orders are excluded from sales and their receipts flagged separately. No refund events occur in this input. A refund workflow needs an agreed reversal rule before use. |
| movement | Sum positive and absolute negative changes separately by product and location. Net equals received less issued. Product filters affect the chart. Its download contains all products. |
| ageing | Pick latest event by time then descending event ID. Keep orders missing an event. Measure from order time to delivery or latest observed order, payment or delivery time. Negative age is suspect. Over 72 hours is a review category only. |
| freshness | Align source and run. Compute processing time minus latest event in minutes where known. Divide total rejects by valid total inputs for the weighted percentage. Count successful terminal runs over successful and failed runs, excluding skips. A run with a failed terminal source fails. |

Sales, unpaid and delivery measures follow filters. Customers counts the full master. Unknown payments and operations remain global. Orders with no delivery event may still be in transit. Review exceptions before changing business decisions.

## Advanced work

The benchmark writes the same safe sales rows to temporary CSV and ZSTD Parquet partitioned by day. It times five executions per layout for the earliest date and requires equal decimal totals. Use the candidate file bytes as a conservative scan proxy, not actual Athena billing or physical I/O. Local cache, startup and hardware affect timing. See [Athena optimization guidance](https://docs.aws.amazon.com/athena/latest/ug/performance-tuning-data-optimization-techniques.html).

Select only needed fields, filter early on date partitions, aggregate each side before joining and cache only approved results keyed by input version, filters and role. Invalidate after late arrivals. Daily partitions here are too small. Prefer a monthly layout at this volume. At scale try 128–256 MiB compressed objects as an initial benchmark target to reduce per-file requests while retaining parallel reads. Count file sizes and leaf folders per dataset before deciding. A scheduled job should rewrite affected partitions to a new version, compare keys, row counts, rejects and monetary totals, then switch catalog pointers atomically where supported. Retain old versions for rollback. Coalescing reduces tasks cheaply but can leave uneven sizes. Repartitioning redistributes skew at shuffle cost. Avoid product-level partition explosions and never rewrite raw input.

## Verification checklist

- [x] E roles, deny and allow tests, customer projection, S3/KMS and Glue/Athena design.
- [x] F catalog, Q1–Q6, independent totals, CSV privacy, dashboard filters and missing-file path.
- [x] Local cost comparison, small-file experiment, evidence, failure record and individual guide.
- [x] Verify Jyosthna’s Parquet and quality schema, rerun all reports and reconcile against the independent controls.
- [x] Compare the local replay with both logged full runs and the team’s published reconciliation.
- [ ] Only if deployed separately, test actual grants, encryption and monitoring in AWS.

## Integrating the team cloud example

Ushodaya’s branch at 7ca0e02 adds config/s3_lake_config.json. Its S3 layout drops the local data/ parent. For that proposed deployment, replace metromart-day07-example with metromart-data-lake-example and map data/raw/, data/curated/ and data/quarantine/ to raw/, curated/ and quarantine/ in **every** resource, list condition, simulator target and test. Keep the approved subprefix physically distinct. Use the team lifecycle windows of 365, 730 and 90 days respectively. Review KMS grants and bucket-key context together. Validate the rendered policies and test raw denial again before connecting any real workload. The checked-in educational example mirrors the local tree.

## CloudWatch simulation and orchestrator handoff

Run the following stages from the repository root with the project Python 3.11 interpreter. The team orchestrator already prepends the interpreter. Use these argument lists.

| Stage | Arguments | Dependencies and outputs |
|---|---|---|
| IAM simulation | `["-m", "src.security_validation"]` | Independent. Writes Evidence/Shreya/permissions.csv. A denial in E01 is expected. |
| Curated analytics | `["-m", "src.analytics", "--mode", "curated"]` | Run after transformation, quality and run logging. Includes catalog registration and six reports. See the integration contract above. |
| Preview only | `["-m", "src.analytics", "--mode", "preview"]` | Separate demonstration using synthetic inputs. Never substitute for a failed curated run. |

Each process returns zero on success. Failures return nonzero. Missing quality or run files are reported in catalog.json and leave affected KPIs unavailable. Fail the final publication check if required inputs are missing. Streamlit is a long-running viewer. Start it separately, outside the orchestrator timeout.

Operations reads the two exports written by the team's monitoring stage. Rerun Streamlit or change a filter after the files change. These global measures are independent of retail filters. Each CSV loads independently. Missing files show a waiting message. Bad columns or values show a warning. No AWS credentials are needed.

- `outputs/monitoring/monitoring_metrics.csv` contains metric, value, unit, timestamp. The newest timestamp per metric wins. Expand the table to see sample times in UTC.
- `outputs/monitoring/cloudwatch_alerts.csv` contains alarm_name, severity, message, timestamp. The latest alerts appear first.
- Recovery success is a **TEST METRIC**. Failures are injected intentionally. The [team export used for validation](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/tree/ca9c3b93c1847cdfbe8b53a6fe2aac38c021bcf1/outputs/monitoring) records one success, four failures and two skips. The earlier recovery log sample has one skip. Both yield 1 / (1 + 4) = 20%. The snapshot records 6,000 stream events, two latency breaches and four alerts. See [the integration check](../Evidence/Shreya/monitoring-validation.txt).

The standalone demo ZIP includes a copy of the two team exports from the linked commit for offline replay. On a fresh branch checkout, use the team's monitoring outputs when available. Do not commit generated team files to the individual branch.


## Curated demonstration

The downloadable ZIP contains an isolated local replay of [Jyosthna’s published transformation](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/6f2722a4e47658137565f6108581156286352c1a). The five Parquet folders, quality summary and [team execution log](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/blob/8286bddda0a8c44e1e1c2c47bf949f04c3a474ff/logs/orchestration_run_log.csv) are demo inputs. Use a fresh workspace for ingestion. Do not publish over the demo folders. The GitHub branch includes individual code and [validation results](../Evidence/Shreya/curated-validation.txt). Generated team inputs remain outside the branch.

After setup, run these commands from the extracted MetroMart directory.

```bash
python -m src.security_validation
python -m src.analytics --mode curated
python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8518 --server.headless true --browser.gatherUsageStats false --theme.base light --theme.primaryColor '#087e71'
```

Open [the local curated dashboard](http://127.0.0.1:8518). The final team export at 8286bdd supersedes the early monitoring snapshot above. The ZIP uses the team’s final quality summary, logs and 17 monitoring metrics with locally regenerated Parquet. One core and two full executions succeeded. Each full execution passed 13 stages. The recovery TEST METRIC is 2 / (2 + 4) = 33.33% with three skips excluded. Four alerts remain visible. The local Q6 report combines five final quality rows with three orchestrator rows. The team’s older Q6 view instead lists two sets of five source rows. Do not add input counts across runs. The customer master lacks event timestamps and its lag stays blank.
