from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
import hashlib
import sqlite3
import duckdb
import json
import uuid

ROOT = Path(__file__).resolve().parents[1]

DATABASE = ROOT / "checkpoints/ingestion_ledger.db"
EVIDENCE = ROOT / "Evidence/Ushodaya"

RUN_ID = "DR_" + uuid.uuid4().hex[:12]

OUTPUT = ROOT / "outputs/disaster_recovery" / RUN_ID

OUTPUT.mkdir(parents=True, exist_ok=False)

started = perf_counter()

print("=" * 72)
print("METROMART - DISASTER RECOVERY SIMULATION")
print("=" * 72)

print("Recovery Run:", RUN_ID)

db = sqlite3.connect(DATABASE)

row = db.execute("""
    SELECT object_key, checksum, record_count
    FROM ingestion_ledger
    WHERE source = 'orders'
    ORDER BY id DESC
    LIMIT 1
""").fetchone()

db.close()

if row is None:
    raise RuntimeError("Raw orders missing from ledger")

object_key, checksum, expected_count = row

raw = ROOT / object_key

assert raw.exists(), "Raw file unavailable"

actual_checksum = hashlib.sha256(
    raw.read_bytes()
).hexdigest()

assert actual_checksum == checksum

print("Raw Backup Integrity: PASSED")

baseline = (
    ROOT / "outputs/recovery_test"
    / f"orders_{checksum}.parquet"
)

assert baseline.exists(), "Reference output missing"

restored = OUTPUT / "restored_orders.parquet"

assert not restored.exists()

print("Simulated Output Unavailable: CONFIRMED")
print("Restoration Source: Preserved Raw Data")

con = duckdb.connect()

con.read_csv(str(raw)).create_view("raw_orders")

rebuild = con.sql("""
    SELECT
        *,
        CAST(quantity AS BIGINT)
        * CAST(unit_price AS DECIMAL(18,2))
        AS gross_amount,

        CAST(quantity AS BIGINT)
        * CAST(unit_price AS DECIMAL(18,2))
        - CAST(discount AS DECIMAL(18,2))
        AS net_amount

    FROM raw_orders
""")

rebuild.write_parquet(
    str(restored),
    compression="snappy"
)

con.read_parquet(str(baseline)).create_view(
    "reference_orders"
)

con.read_parquet(str(restored)).create_view(
    "restored_orders"
)

reference = con.execute("""
    SELECT
        COUNT(*),
        COUNT(DISTINCT order_id),
        SUM(net_amount)
    FROM reference_orders
""").fetchall()[0]

recovered = con.execute("""
    SELECT
        COUNT(*),
        COUNT(DISTINCT order_id),
        SUM(net_amount)
    FROM restored_orders
""").fetchall()[0]

differences = con.execute("""
    SELECT COUNT(*)
    FROM (
        (
            SELECT * FROM reference_orders
            EXCEPT ALL
            SELECT * FROM restored_orders
        )
        UNION ALL
        (
            SELECT * FROM restored_orders
            EXCEPT ALL
            SELECT * FROM reference_orders
        )
    ) AS differences
""").fetchall()[0][0]

con.close()

assert recovered[0] == expected_count
assert recovered[0] == recovered[1]
assert reference == recovered
assert differences == 0

duration = round(perf_counter() - started, 4)

print("-" * 72)
print(f"Reference Orders   : {reference[0]:,}")
print(f"Restored Orders    : {recovered[0]:,}")
print(f"Unique Orders      : {recovered[1]:,}")
print(f"Reference Net Sales: {reference[2]:,.2f}")
print(f"Restored Net Sales : {recovered[2]:,.2f}")
print("Row Differences    :", differences)
print("Recovery Time      :", duration, "seconds")

print("-" * 72)

print("1. Raw Integrity: PASSED")
print("2. Output Reconstruction: PASSED")
print("3. Record Count Validation: PASSED")
print("4. Unique Order Validation: PASSED")
print("5. Sales Reconciliation: PASSED")
print("6. Full Row Comparison: PASSED")

report = {
    "run_id": RUN_ID,
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "recovery_source": object_key,
    "raw_checksum": checksum,
    "reference_count": reference[0],
    "restored_count": recovered[0],
    "reference_net_sales": str(reference[2]),
    "restored_net_sales": str(recovered[2]),
    "row_differences": differences,
    "local_recovery_seconds": duration,
    "target_rto_minutes": 30,
    "target_rpo_minutes": 15,
    "scope": "Local orders dataset reconstruction",
    "status": "SUCCESS"
}

(EVIDENCE / f"{RUN_ID}_disaster_recovery.json").write_text(
    json.dumps(report, indent=2)
)

print("=" * 72)
print("ALL 6 DISASTER RECOVERY CHECKS PASSED")
print("DISASTER RECOVERY STATUS: SUCCESS")
print("=" * 72)
