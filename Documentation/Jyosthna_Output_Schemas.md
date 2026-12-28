# Share with Shreya — MetroMart curated tables
All IDs and enumerations are strings. Timestamp values are UTC and daily Hive event_date partitions are derived from event timestamps. Columns listed below retain the names in the team input guide.

| Canonical folder | Schema | Grain |
|---|---|---|
| data/curated/orders/ | order_id, customer_id, product_id, channel, order_timestamp (timestamp), quantity (int), unit_price (decimal18,2), discount (decimal18,2), order_status, gross_amount (decimal30,2), net_amount (decimal30,2), event_date | order_id |
| data/curated/payments/ | payment_id, order_id, payment_timestamp (timestamp), payment_amount (decimal18,2), payment_status, payment_method, event_date | payment_id |
| data/curated/customers/ | customer_id, city, customer_segment (email excluded) | customer_id |
| data/curated/inventory/ | event_id, product_id, event_timestamp (timestamp), location_id, stock_change (int), event_type, event_date | event_id |
| data/curated/deliveries/ | event_id, order_id, event_timestamp (timestamp), delivery_status, location_id, event_date | event_id |

Use DuckDB read_parquet('data/curated/orders/**/*.parquet', hive_partitioning=true) and corresponding paths. Extra stream_events and event_windows_5min folders provide operational data. Do not query outputs/jyosthna_generations as a combined table. Wait for publish journal to disappear before querying canonical directories.

Quality summary: outputs/quality/quality_summary.csv (dataset, run_id, source_rows, batch_rows, stream_payload_rows, accepted, rejected, duplicate_rows, rejection_pct, schema_status, max_event_time_utc, started_at, ended_at, status).

Baseline expected controls from original six source files: 28,000 orders, 27,000 payments, 5,000 customers, 8,000 inventory, 20,000 deliveries, net order value 96,814,869.00. Unmatched successful payment orders: 10; unpaid orders: 1,010; matched successful amount discrepancies: 20; orders without delivery events: 8,000. Aggregate payments by order before joining; preserve unmatched payments and do not equate order value with recognized revenue.
