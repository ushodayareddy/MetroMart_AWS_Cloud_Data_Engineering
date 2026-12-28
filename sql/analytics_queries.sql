-- Q1 | Confirmed order lines in the selected sales cohort
CREATE VIEW daily_sales AS
SELECT sale_date, channel, city, count(DISTINCT order_id) AS orders,
       sum(quantity) AS units, sum(gross) AS gross_sales, sum(net) AS net_sales
FROM selected GROUP BY ALL ORDER BY sale_date, channel, city;

-- Q2 | Independent leaderboards. A product may qualify twice.
CREATE VIEW top_products AS
WITH totals AS (
    SELECT product_id, sum(quantity) AS units, sum(net) AS net_sales
    FROM selected GROUP BY product_id
), ranks AS (
    SELECT *, row_number() OVER (ORDER BY net_sales DESC, product_id) AS sales_rank,
              row_number() OVER (ORDER BY units DESC, product_id) AS unit_rank
    FROM totals
)
SELECT * FROM ranks WHERE sales_rank <= 10 OR unit_rank <= 10 ORDER BY sales_rank;

-- Q3 | Aggregate independently. Retain orphans even when no sale exists.
CREATE VIEW reconciliation AS
WITH amounts AS (
    SELECT order_id, sum(net) AS due FROM sales GROUP BY order_id
), receipts AS (
    SELECT order_id, count(*) AS attempts,
           count(*) FILTER (WHERE payment_status='SUCCESS') AS successes,
           count(*) FILTER (WHERE payment_status='FAILED') AS failed,
           count(*) FILTER (WHERE payment_status='PENDING') AS pending,
           sum(CASE WHEN payment_status='SUCCESS' THEN payment_amount ELSE 0 END) AS paid
    FROM payments GROUP BY order_id
)
SELECT order_id, due, coalesce(paid,0) AS paid, coalesce(attempts,0) AS attempts,
       coalesce(successes,0) AS successes, coalesce(failed,0) AS failed, coalesce(pending,0) AS pending,
       coalesce(paid,0)-coalesce(due,0) AS difference,
       CASE WHEN due IS NULL AND order_id IN (SELECT order_id FROM orders) THEN 'EXCLUDED_ORDER'
            WHEN due IS NULL THEN 'UNMATCHED'
            WHEN coalesce(successes,0)=0 OR (paid=0 AND due>0) THEN 'UNPAID'
            WHEN paid=due THEN 'MATCHED'
            WHEN paid<due THEN 'PARTIAL'
            ELSE 'OVERPAID' END AS outcome
FROM amounts FULL OUTER JOIN receipts USING(order_id)
WHERE due IS NULL OR order_id IN (SELECT order_id FROM selected)
ORDER BY order_id;

-- Q4 | Signed movements. No opening balance is available.
CREATE VIEW movement AS
SELECT product_id, location_id, count(*) AS events,
       sum(greatest(stock_change,0)) AS received, sum(greatest(-stock_change,0)) AS issued,
       sum(stock_change) AS net_change
FROM inventory GROUP BY ALL ORDER BY product_id, location_id;

-- Q5 | Freeze the clock at the latest observed transaction or delivery.
CREATE VIEW ageing AS
WITH clock AS (
    SELECT greatest((SELECT max(order_timestamp) FROM orders),
                    (SELECT max(payment_timestamp) FROM payments),
                    (SELECT max(event_timestamp) FROM deliveries)) AS as_of
), latest AS (
    SELECT * FROM deliveries
    QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY event_timestamp DESC,event_id DESC)=1
), ages AS (
    SELECT order_id, coalesce(delivery_status,'MISSING') AS delivery_status,
           as_of, event_timestamp AS last_event,
           CASE WHEN delivery_status='DELIVERED' THEN event_timestamp ELSE as_of END
           - order_timestamp AS elapsed
    FROM selected LEFT JOIN latest USING(order_id) CROSS JOIN clock
)
SELECT order_id, delivery_status, as_of, last_event, round(epoch(elapsed)/3600,2) AS age_hours,
       CASE WHEN elapsed < interval '0 hours' THEN 'CHECK TIME'
            WHEN elapsed <= interval '24 hours' THEN '0-24 h'
            WHEN elapsed <= interval '72 hours' THEN '24-72 h' ELSE 'Over 72 h' END AS age_band
FROM ages ORDER BY order_id;

-- Q6 | Operational measurements belong to the same source and run.
CREATE VIEW freshness AS
WITH merged AS (
    SELECT source,run_id, coalesce(r.processed_at,q.processed_at) AS processed_at,
           coalesce(q.latest_event,r.latest_event) AS latest_event,
           coalesce(q.total,r.total) AS total, coalesce(q.accepted,r.accepted) AS accepted,
           coalesce(q.rejected,r.rejected) AS rejected, coalesce(q.duplicates,r.duplicates) AS duplicates,
           coalesce(r.status,q.status) AS status
    FROM quality q FULL OUTER JOIN runs r USING(source,run_id)
)
SELECT *, CASE WHEN rejected<=total THEN round(100.0*rejected/nullif(total,0),3) END AS reject_pct,
       CASE WHEN processed_at>=latest_event THEN round(epoch(processed_at-latest_event)/60,2) END AS lag_minutes
FROM merged ORDER BY processed_at DESC, source,run_id;
