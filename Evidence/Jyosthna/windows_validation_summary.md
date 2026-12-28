# Windows execution evidence summary — 28 December 2026

This summary is based on Jyosthna's actual Windows Command Prompt screenshots, not a fabricated terminal log. Original screenshots are preserved under `Screenshots/Jyosthna/`. Raw verification and quality CSV captured on the laptop are separate files.

- Python 3.11.9, PySpark 4.0.1, PyArrow 26.0.1; pip check: no broken requirements.
- Input manifest: all six SHA-256 checks passed after restoring the original stream file bytes.
- Run 1: `20261228T091854-6149aeab`; PASS, 6,000 new stream lines.
- Run 2: `20261228T092459-94b78a99`; PASS, 0 new stream lines and unchanged verified business counts and net order value.
- Both runs: 88,000 accepted business records; 0 rejected and 0 duplicate rows; 6,000 accepted stream envelopes; checkpoint line 6,000.
- Late events S3000 and S5000 (7,200 s latency each) retained.
- Gross 97,442,060.00 minus discounts 627,191.00 = net 96,814,869.00.
- Reconciliation: unmatched payments 10, unpaid orders 1,010, amount mismatch 20, missing deliveries 8,000.
- Automated unit tests: 10, all passed, 47.510 s. Controlled invalid-record and schema-drift fixtures verified; baseline inputs were not modified for these tests.
- Independent verification: PASS for both runs, including unique keys, Snappy, customer email exclusion and source-to-curated financial reconciliation.
- Local Windows Arrow writer mode was used; AWS deployment was not performed. Spark startup warnings did not prevent successful execution.
