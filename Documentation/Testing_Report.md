# Day 07 | Test and reconciliation report

**Reference commit** 8286bdd · **Environment** macOS, Python 3.11, Java 21, Spark 4.0.1 · **Scope** synthetic baseline and isolated fault tests

## End-to-end acceptance

| Measure | First run | Replay |
|---|---:|---:|
| Run | [PIPE_f84e3e6a662f](../Evidence/Ushodaya/PIPE_f84e3e6a662f_orchestration.json) | [PIPE_3fc6f6cb5fdc](../Evidence/Ushodaya/PIPE_3fc6f6cb5fdc_orchestration.json) |
| Successful stages | 13/13 | 13/13 |
| Duration | 21.0967 s | 21.9277 s |
| New stream lines | 6,000 | 0 |
| Accepted stream envelopes | 6,000 | 6,000 |
| Quarantined envelopes | 0 | 0 |
| Orders | 28,000 | 28,000 |
| Net sales | ₹96,814,869.00 | ₹96,814,869.00 |

The local suite passed 35 tests in 18.28 seconds. The eight business assertions separately checked curated mode, orders, net sales, customers, unpaid orders, unmatched payments, amount mismatches and missing deliveries. They are separate checks outside the pytest count.

## Failure evidence

| Scenario | Observed result | Evidence |
|---|---|---|
| Duplicate delivery | The raw replay skipped all six deliveries. Full replay preserved orders and sales. | [Replay](../Screenshots/Ushodaya/52_Final_Replay_Reconciliation.png) |
| Late arrivals | S3000 and S5000 were retained within the lookback. | [Late events](../Evidence/Ushodaya/Late_Events_Report.csv) |
| Schema drift | Approved alias accepted and missing required column quarantined. | [Tests 01 and 02](../tests/test_data_quality.py) |
| Partial failure | Orders recovery restarted after the deliberate stop. A separate publication test restored the previous generation. | [Recovery](../Evidence/Ushodaya/Recovery_Validation_Report.csv) · [Rollback test](../tests/test_data_quality.py) |
| Permission denial | Offline analytics-role raw write denied. | [E01](../Evidence/Shreya/permissions.csv) |
| Bad records | Controlled tests rejected malformed JSON, invalid timestamps, missing IDs and invalid business values. | [Quality tests](../tests/test_data_quality.py) |

## Interpreting the metrics

The baseline quality report shows zero rejects. Failure fixtures were separate. The 100% publication KPI refers to the logged successful publications. The recovery exercise includes deliberate failures and earlier DuckDB errors. Use the orchestration logs for pipeline failures. Do not interpret these measures as an uptime guarantee.

The isolated orders rebuild took 0.2925 seconds and restored 25,000 orders with zero row differences. This does not measure whole-system disaster recovery. The proposed 30-minute RTO and 15-minute RPO remain design targets.

[Suite evidence](../Screenshots/Ushodaya/48_Final_35_Test_Validation.png) · [Business totals](../Screenshots/Ushodaya/51_Final_Business_Validation.png) · [Dashboard](../Screenshots/Ushodaya/53_Final_Dashboard_Overview.png)
