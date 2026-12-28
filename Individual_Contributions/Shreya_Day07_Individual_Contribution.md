# Shreya Thapa Magar • MetroMart AWS Serverless Data Lake

**Analytics, Security and Cloud Governance Engineer** · Missions E and F · 28 December 2026

MetroMart receives sales and delivery updates from multiple channels. My task is to explain differences between orders and payments while protecting customer details and making processing failures visible. I used Python 3.11, DuckDB, Streamlit, Plotly, PyArrow, IAM JSON and pytest. Development, tests and documentation were AI-assisted with Codex.

## Data flow

```mermaid
flowchart LR
  A[Batch CSV and stream JSON] --> B[Raw arrivals]
  B --> C[Team validation]
  C --> D[Quarantine]
  C --> E[Curated Parquet]
  E --> F[Safe catalog]
  A -. Separate temporary preview .-> F
  G[Quality and run logs] --> F
```

## Analytics workflow

```mermaid
flowchart LR
  C[DuckDB catalog] --> S[Confirmed sales]
  S --> R[Daily sales and ranks]
  S --> P[Payment totals per order]
  S --> L[Latest delivery per order]
  C --> I[Inventory by location]
  C --> Q[Quality by source and run]
  R & P & L & I & Q --> V[CSV and Streamlit]
```

Ushodaya owns lake layout and recovery. Jyosthna owns ingestion and curated output. I used their input guide and a restricted recovery log extract. I ran Jyosthna’s published transformation in isolation, registered its five Parquet datasets and verified the quality summary. Ushodaya’s final log records one successful core execution and two successful full 13-stage runs. No AWS services were deployed. S3 maps to lake directories, Glue Catalog to registered schemas, Athena to DuckDB, CloudWatch to logs and QuickSight to Streamlit. IAM is simulated and KMS is a design.

## Local results

| Measure | Batch preview | Curated local replay |
|---|---:|---:|
| Confirmed orders | 25,000 | 28,000 |
| Net sales, source units | 96,214,869.00 | 96,814,869.00 |
| Unpaid | 1,010 | 1,010 |
| Orphan payments | 10 | 10 |
| Amount discrepancies | 20 | 20 |
| No delivery event | 5,000 | 8,000 |

The stream adds 600,000.00 in net sales. Twenty overpayments total 100.00 above the amount due. The six recovery examples include one success, four failures and a skip. The 20% success rate excludes the skip. The sample reports zero rejects, with no event freshness timestamps. These figures describe failure exercises only.

[Run and SQL guide](../Documentation/Shreya_README.md) covers all six queries, filters, tools, inputs, exports and recovery. [Security design and matrix](../security/security_design.md) explains why ingestion can write raw, transformation can process it and analytics cannot change it. E01 denied the simulated raw write. E02 allowed ingestion. Customer email and segment were removed from the lookup. No customer identifiers or emails were found in the seven preview CSV exports.

The original preview benchmark for December 1 returned 4,665,555.00 in both layouts. Candidate bytes fell from 2,174,244 to 22,312 with a single matching partition. Median elapsed time was 38.421 ms versus 2.334 ms. All 22 temporary Parquet files were below 1 MiB. Daily folders at this scale create needless file overhead. Neither timings nor file sizes establish cloud cost savings.

## Curated integration check

The [six reports](../Evidence/Shreya/curated-validation.txt) agree with independent source calculations. The [catalog](../Evidence/Shreya/curated-catalog.json) records the schemas, file sizes and timing. The [quality and execution rows](../Evidence/Shreya/curated-freshness.csv) show zero rejected records out of 88,000. Four datasets have event timestamps. Customer master lag is unknown. [Payment totals](../Evidence/Shreya/curated-reconciliation.csv) agree with the combined preview. The 100% run success card covers all three logged runs. The recovery test rate is a separate measurement. Quality column aliases and a publication journal check were added after testing against the producer schema.

## Implementation and evidence

- src/catalog.py registers typed, allowlisted sources. src/analytics.py binds filters, runs sql/analytics_queries.sql and exports results. dashboard/app.py presents six sections and downloadable reports.
- security/*_policy.json and src/security_validation.py define and evaluate access. The [permission log](../Evidence/Shreya/permissions.csv) records 13 decisions with timestamps.
- tests/test_permissions.py, tests/test_analytics.py and tests/test_dashboard.py cover policy precedence, independently computed Decimal totals, split attempts, missing events, partitioned input, empty and invalid metrics, exports and filtering. [26 tests passed](../Evidence/Shreya/tests.txt).
- The first dashboard run failed because DuckDB 2.0.1 lacked fetch_arrow_table. Switching to the relation's to_arrow_table fixed download generation. A browser check exposed clipped axes. Increasing Plotly margins restored labels.
- [Screenshot index](../Screenshots/Shreya/Index.md) and [combined preview](../Evidence/Shreya/preview/analytics/catalog.json) distinguish live captures and log excerpts. Protect sensitive data at storage as well as in the dashboard. Reconcile at the business key before joining.
- [Individual branch](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/tree/shreya-analytics-security) · [Commits](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commits/shreya-analytics-security) · [Pull request #3](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/pull/3)

### Operations dashboard

I connected the CloudWatch simulation in dashboard/monitoring.py. The [initial team snapshot](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/tree/ca9c3b93c1847cdfbe8b53a6fe2aac38c021bcf1/outputs/monitoring) contains 15 metrics and four alerts. One alert is critical and three are warnings. Recovery success is a **TEST METRIC** because failures are deliberately injected. The later snapshot adds another skipped run. The rate stays at 20%. Missing exports leave the rest of the dashboard available. [Integration evidence](../Evidence/Shreya/monitoring-validation.txt) · [Operations screenshot](../Screenshots/Shreya/16-operations.png)

The [final team export](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/tree/8286bddda0a8c44e1e1c2c47bf949f04c3a474ff/outputs/monitoring) has 17 metrics and four alerts. It supersedes the initial snapshot for the [curated demonstration](../Screenshots/Shreya/curated-16-operations.png). Recovery is 33.33% with two successes, four injected failures and three skips excluded. My local replay uses the published quality summary and logs with locally regenerated Parquet. The team orchestrator already includes the security and analytics stages.

### Selected commits

- [IAM design](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/c937d0ce6855abe7f5e461204400b51cd94d19da)
- [Python modules](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/80bb6aa32e73baa9222947f451170dd411bd135c)
- [SQL reports](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/7c7dd1517b6e73fdb6dc420bd00345187decec87)
- [Dashboard](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/871b881e247403cea518ae154a289b441597d4a6)
- [Automated tests](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/4b8348ed5af56ade7ece719549f1939a20ac7e3f)
- [Screenshots](https://github.com/ushodayareddy/MetroMart_AWS_Cloud_Data_Engineering/commit/9f282fa0b4b931559970893b53eaca3a7659a8e4)
