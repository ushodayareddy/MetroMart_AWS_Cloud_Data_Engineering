# Ushodaya Namala | Day 07 individual contribution
**Team leader · Missions A and D · Integration**

I generated the six synthetic inputs and recorded their SHA-256 hashes. I built the partitioned raw landing process and SQLite ledger, then used the ledger to verify existing files before processing a repeat delivery.

I implemented the two-batch incremental exercise, persistent checkpoints, late-event handling and replay checks. In a separate orders test I interrupted processing after landing, restarted it and verified that sales stayed unchanged. I also rebuilt the orders output from preserved raw data and compared every row.

## Integration decisions

I combined Jyosthna’s PySpark publication with Shreya’s SQL analytics and security checks. I connected the shared raw ledger, mapped quality columns for monitoring, and added source-level execution records. The full orchestrator tracks attempts, duration, stage failures and acceptance results.

A DuckDB query left an unfinished result during recovery. I consumed the complete aggregate result before reusing the connection and repeated the failure, restart and replay sequence. I kept the earlier failures in the audit trail.

## Evidence

- [Core implementation](../src/orchestrator.py) and [integration checks](../src/team_checks.py)
- [Recovery evidence](../Evidence/Ushodaya/Recovery_Validation_Report.csv) and [source validation](../Evidence/Ushodaya/Final_Quality_Summary.csv)
- [Final replay](../Screenshots/Ushodaya/52_Final_Replay_Reconciliation.png) and [35 automated tests](../Screenshots/Ushodaya/48_Final_35_Test_Validation.png)

Both full runs completed 13 stages. The replay consumed zero new stream lines and retained 28,000 orders and ₹96,814,869.00 net sales. The exercise ran locally with one publisher.
