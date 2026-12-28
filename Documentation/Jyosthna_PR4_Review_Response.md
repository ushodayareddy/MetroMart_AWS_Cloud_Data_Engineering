# PR #4 – Sourcery review response
Branch: `jyosthna-ingestion-transformation`; original reviewed commit: `6f2722a`.
The correction addresses the 16 review threads visible on PR #4. It preserves all five established business table schemas and adds only the contract-approved JSON payload column to the stream event table. Usha should review that additive change before merging.

| Finding | Correction | Regression evidence |
|---|---|---|
| Concurrent publishes corrupt canonical data | Shared process lock; prior checkpoint verified under lock; publication and recovery serialized. | tests 16, 17, 21 |
| Recovery removes a live publication | Entire run plus recovery, verifier and raw landing hold the same per-repository lock; recover reads durable commit marker under lock. | tests 16, 17, 21 |
| Malformed CSV stops the batch | Catch parsing errors, record malformed rows and continue from recoverable boundaries; malformed header holds publication. Unterminated quoted record may consume the rest of the file; quarantine that region, not guessed records. | test 10 |
| Partial raw files block retries | Write temporary sibling, flush/fsync, atomic non-overwriting hard-link into final path; abandoned temp names ignored. | test 11 |
| Appended events cannot be ingested | Validate original stream manifest prefix and committed prefix while allowing appended complete lines; batch hashes remain strict. | test 12 |
| Windows checkout fails hash validation | .gitattributes marks manifest-tracked data inputs -text; fixture checkout with core.autocrlf=true preserves both LF and CRLF. | test 20 |
| Sensitive emails enter quarantine | Redact customer raw reject evidence in CSV and Spark reject paths; keep reason and source/row. | tests 10, 18 |
| Unlisted stream fields persist | Reject unknown envelope/payload keys; no unapproved data in accepted checkpoint or curated payload; raw stream reject evidence redacted. | test 14 |
| Partial stream records are lost | Only complete LF-terminated lines are consumed, hashed or checkpointed. | test 13 |
| Stream money values lose precision | Parse numeric decimal JSON tokens as Decimal, serialize exactly and stage exact strings through Spark. | tests 14, 19 |
| Infinite payload numbers abort ingestion | Reject out-of-range/non-finite numerical tokens; guard fingerprint serialization; continue. | test 14 |
| Rejected event IDs can later be accepted | Reserve valid fingerprints before late-event disposition; persist across restart, migrate legacy checkpoints from verified prefix. | test 15 |
| Curated stream payload is lost | Add payload_json containing original contract-approved payload types and fields (excluding undeclared/sensitive keys). | test 19; independent verifier |
| Rejected rows remain accepted | Assert exact accepted IDs, payloads and dedup winner, plus rejected lines. | tests 04, 06 |
| Checkpoint commit goes untested | Actual callback writes and checks checkpoint, including rollback, no-op and after-commit failure. | tests 05, 17, 21 |
| String columns pass type check | Assert Arrow decimal128(30,2) and timestamp(us) schema plus values. | test 09 |

## Apply safely and validate
- This is a local filesystem simulation, not distributed locking or an AWS production transaction. All writers must cooperate; external readers need orchestration or the same lock. Local hard links are required for immutable raw publication.
- Do not delete the lock file during execution. OS locking automatically releases on process termination. Do not commit the lock, checkpoint, raw files, curated files, quarantine or generated outputs.
- Existing legacy checkpoints are migrated from checked bytes. Existing prior unredacted quarantine/report files are not rewritten or erased; restrict access, and coordinate any cleanup with Usha. If an old raw snapshot is actually damaged, the checksum still refuses it: do not overwrite a damaged immutable snapshot without authorized recovery.
- Preserve original shared source bytes. No team data input, manifest, generator or dependency file is changed by this package. Do not use --allow-modified-input on the real baseline.
- The original six inputs remain the independent baseline verifier's fixed scope. Appends, malformed sections and crash behavior are exercised in controlled temporary tests.
- New test logs supplied with this correction are genuine Linux reference results, not Windows screenshots or team integration results. Rerun on Windows and capture your own evidence before notifying Usha.

## Reference validation completed
Linux / Python 3.12, Java 21, PySpark 4.0.1 and PyArrow; local Arrow Snappy writer used to exercise the same data path selected on Windows.

- 20 tests passed together, plus 2 additional Git checkout and abrupt-process-crash recovery regression tests passed in a focused run (22 tests total).
- Original team manifest: all six input hashes match.
- Initial run and replay: 88,000 accepted business records, 6,000 accepted stream envelopes, 0 baseline rejected/duplicate records, 2 eligible late events; replay 0 new lines.
- Exact net sales: 96,814,869.00; gross 97,442,060.00; discounts 627,191.00.
- All seven curated outputs match the previous reference on every original column, with zero row differences. New initial/replay outputs match on every column including payload_json. Existing stream checkpoint migration also verified against the actual pre-review baseline.
- Team integration review and Sourcery rerun are pending. Do not claim bot approval until GitHub and Usha have reviewed the pushed changes.

## Windows execution commands (existing branch, repository root)
Confirm the existing branch and status before extracting. This ZIP intentionally contains only changed source, documentation, tests, attributes and reference evidence. If .gitattributes already exists locally, preserve its existing rules and merge the two data/input rules rather than silently removing rules.
```cmd
git branch --show-current
git status --short
python -m zipfile -e "%USERPROFILE%\Downloads\Day07_Jyosthna_Sourcery_Corrections.zip" .
python -W ignore::ResourceWarning -m unittest discover -s tests -p test_data_quality.py -v
python -m src.run_jyosthna --writer arrow
python -m src.verify_jyosthna
python -m src.run_jyosthna --writer arrow
python -m src.verify_jyosthna
```
No checkpoint reset required. On the existing baseline checkpoint, both reruns should normally report 0 new stream lines. If an input checksum fails, stop and compare against the manifest; never regenerate team files or disable checks to make the test pass. Do not merge PR #4 yourself unless team lead expressly approves.

Capture genuine Windows evidence, then stage only the intended files:
```cmd
git add .gitattributes src/jyosthna_lock.py src/batch_ingestion.py src/data_quality.py src/publish_curated.py src/run_jyosthna.py src/stream_ingestion.py src/transformation.py src/verify_jyosthna.py tests/test_data_quality.py
git add Documentation/Jyosthna_B_C_README.md Documentation/Jyosthna_Output_Schemas.md Documentation/Jyosthna_PR4_Review_Response.md Evidence/Jyosthna/review_reference_*
git diff --cached --stat
git diff --cached --check
git commit -m "Address PR 4 Sourcery reliability and data quality findings"
git push origin jyosthna-ingestion-transformation
```
If you capture additional actual Windows screenshots or logs, stage only those new named evidence files. Avoid git add . (generated and shared input files can be present). PR #4 updates automatically on the same branch. Ask Usha for final integration review.
