# MetroMart synthetic data
Run python src/generate_data.py at repository root to regenerate inputs and checksums. Use copies for failure tests. Keep the ingestion ledger separate.

Jyosthna can read stream_events.json as newline-delimited JSON with order and payment payloads. Preserve UTC timestamps, deduplicate event_id and checkpoint by line after successful processing. S3000 and S5000 arrive two hours late. Try a 15-minute watermark and 24-hour lookback. Standardise channel to uppercase and exclude email from analytics.

Shreya can check 10 unmatched payments, 1,010 unpaid orders and 20 matched amount discrepancies. Expect 5,000 orders without delivery events in batch and 8,000 after streaming. Aggregate successful payments by order before joining. Apply discount once per order. The stream adds 3,000 orders worth 600,000 in net sales.
