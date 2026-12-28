from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
import sqlite3
import hashlib
import argparse
import duckdb
import uuid
import csv
import json
import os

ROOT = Path(__file__).resolve().parents[1]

DATABASE = ROOT / "checkpoints/ingestion_ledger.db"
OUTPUT = ROOT / "outputs/recovery_test"
LOGS = ROOT / "logs"
EVIDENCE = ROOT / "Evidence/Ushodaya"

for folder in [OUTPUT, LOGS, EVIDENCE]:
    folder.mkdir(parents=True, exist_ok=True)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def save_log(record):
    path = LOGS / "recovery_run_log.csv"

    write_header = not path.exists() or path.stat().st_size == 0

    with path.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(record.keys())
        )

        if write_header:
            writer.writeheader()

        writer.writerow(record)

    evidence = EVIDENCE / (
        record["run_id"] + "_recovery.json"
    )

    evidence.write_text(
        json.dumps(record, indent=2),
        encoding="utf-8"
    )


def run_recovery(inject_failure=False):

    run_id = "REC_" + uuid.uuid4().hex[:12]
    started = utc_now()
    timer = perf_counter()

    record = {
        "run_id": run_id,
        "start_time": started,
        "end_time": "",
        "status": "RUNNING",
        "source": "orders",
        "input_count": 0,
        "output_count": 0,
        "rejected_count": 0,
        "new_records": 0,
        "net_sales": "",
        "duration_seconds": 0,
        "error_summary": ""
    }

    temporary = None
    con = duckdb.connect()

    print("=" * 65)
    print("METROMART - FAILURE RECOVERY TEST")
    print("=" * 65)
    print("Run ID:", run_id)

    try:
        if not DATABASE.exists():
            raise FileNotFoundError("Ingestion ledger missing")

        db = sqlite3.connect(DATABASE)

        try:
            row = db.execute("""
                SELECT object_key, checksum, record_count
                FROM ingestion_ledger
                WHERE source = 'orders'
                ORDER BY id DESC
                LIMIT 1
            """).fetchall()[0]
        finally:
            db.close()

        if not row:
            raise RuntimeError("No landed orders found")

        object_key, checksum, expected_count = row

        raw_file = ROOT / object_key

        if not raw_file.exists():
            raise FileNotFoundError(raw_file)

        actual_checksum = hashlib.sha256(
            raw_file.read_bytes()
        ).hexdigest()

        if actual_checksum != checksum:
            raise RuntimeError("Raw checksum mismatch")

        print("Raw Landing: VERIFIED")
        print("Checksum: VERIFIED")

        con.read_csv(str(raw_file)).create_view("raw_orders")

        input_count, unique_count, expected_sales = con.execute("""
            SELECT
                COUNT(*),
                COUNT(DISTINCT order_id),
                SUM(
                    CAST(quantity AS BIGINT)
                    * CAST(unit_price AS DECIMAL(18,2))
                    - CAST(discount AS DECIMAL(18,2))
                )
            FROM raw_orders
        """).fetchall()[0]

        record["input_count"] = input_count

        if input_count != expected_count:
            raise RuntimeError("Input count mismatch")

        if unique_count != input_count:
            raise RuntimeError("Duplicate input order IDs")

        print(f"Input Orders: {input_count:,}")

        final_file = OUTPUT / f"orders_{checksum}.parquet"

        if final_file.exists():
            print("Existing committed output found")

            if inject_failure:
                raise RuntimeError(
                    "Output already exists. Failure test "
                    "requires an unprocessed batch."
                )

            status = "SKIPPED"

        else:
            if inject_failure:
                print("Injecting failure before Parquet output")

                raise RuntimeError(
                    "Simulated failure after raw landing "
                    "and before output generation"
                )

            print("Processing pending raw orders...")

            temporary = OUTPUT / f"{run_id}.tmp.parquet"

            result = con.sql("""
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

            result.write_parquet(
                str(temporary),
                compression="snappy"
            )

            status = "SUCCESS"

        check_file = (
            temporary if temporary is not None else final_file
        )

        con.read_parquet(str(check_file)).create_view(
            "recovered_orders"
        )

        output_count, unique_output, output_sales = con.execute("""
            SELECT
                COUNT(*),
                COUNT(DISTINCT order_id),
                SUM(net_amount)
            FROM recovered_orders
        """).fetchall()[0]

        if output_count != input_count:
            raise RuntimeError("Output count mismatch")

        if unique_output != input_count:
            raise RuntimeError("Duplicate output orders")

        if output_sales != expected_sales:
            raise RuntimeError("Sales reconciliation failed")

        if temporary is not None:
            os.replace(temporary, final_file)
            record["new_records"] = output_count

        record["output_count"] = output_count
        record["net_sales"] = str(output_sales)
        record["status"] = status

        print(f"Output Orders: {output_count:,}")
        print(f"Unique Orders: {unique_output:,}")
        print(f"Net Sales: {output_sales:,.2f}")
        print(f"New Records: {record['new_records']:,}")
        print("Record Reconciliation: PASSED")
        print("Sales Reconciliation: PASSED")
        print("Duplicate Prevention: PASSED")
        print("Run Status:", status)

    except Exception as error:
        record["status"] = "FAILED"
        record["error_summary"] = str(error)

        print("Run Status: FAILED")
        print("Failure Reason:", error)

    finally:
        con.close()

        if temporary is not None and temporary.exists():
            temporary.unlink()

        record["end_time"] = utc_now()

        record["duration_seconds"] = round(
            perf_counter() - timer, 4
        )

        save_log(record)

        print("Run Log Saved")
        print("=" * 65)

    return record


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fail",
        action="store_true",
        help="Simulate failure before output generation"
    )

    args = parser.parse_args()

    result = run_recovery(args.fail)

    if result["status"] == "FAILED":
        raise SystemExit(1)
