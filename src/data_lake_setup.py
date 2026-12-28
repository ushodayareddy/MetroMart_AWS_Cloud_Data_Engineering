from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
import hashlib
import sqlite3
import uuid
import csv
import json

ROOT = Path(__file__).resolve().parents[1]

INPUT = ROOT / "data/input"
RAW = ROOT / "data/raw"
QUARANTINE = ROOT / "data/quarantine"
CURATED = ROOT / "data/curated"
LOGS = ROOT / "logs"
CHECKPOINTS = ROOT / "checkpoints"
EVIDENCE = ROOT / "Evidence/Ushodaya"

DATABASE = CHECKPOINTS / "ingestion_ledger.db"

SOURCES = {
    "orders_batch.csv": "orders",
    "payments_batch.csv": "payments",
    "inventory_events.csv": "inventory",
    "delivery_events.csv": "deliveries",
    "customer_master.csv": "customers",
    "stream_events.json": "stream"
}


def create_zones():
    for folder in [
        RAW, QUARANTINE, CURATED,
        LOGS, CHECKPOINTS, EVIDENCE
    ]:
        folder.mkdir(parents=True, exist_ok=True)


def calculate_checksum(content):
    return hashlib.sha256(content).hexdigest()


def count_records(path):
    with path.open(encoding="utf-8", newline="") as file:
        if path.suffix == ".csv":
            return sum(1 for _ in csv.reader(file)) - 1

        return sum(1 for line in file if line.strip())


def initialize_ledger(connection):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS ingestion_ledger (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            source TEXT NOT NULL,
            file_name TEXT NOT NULL,
            object_key TEXT NOT NULL,
            checksum TEXT NOT NULL,
            arrival_time TEXT NOT NULL,
            record_count INTEGER NOT NULL,
            file_size_bytes INTEGER NOT NULL,
            status TEXT NOT NULL,
            UNIQUE(source, checksum)
        )
    """)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS arrival_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            source TEXT NOT NULL,
            file_name TEXT NOT NULL,
            checksum TEXT NOT NULL,
            arrival_time TEXT NOT NULL,
            status TEXT NOT NULL
        )
    """)

    connection.commit()


def export_table(connection, table, destination):
    cursor = connection.execute(
        f"SELECT * FROM {table} ORDER BY id"
    )

    with destination.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow(
            [column[0] for column in cursor.description]
        )
        writer.writerows(cursor.fetchall())


def run_ingestion():
    create_zones()

    run_id = "RUN_" + uuid.uuid4().hex[:12]
    started = datetime.now(timezone.utc)

    connection = sqlite3.connect(DATABASE)
    initialize_ledger(connection)

    counts = Counter()
    new_records = 0
    results = []

    print("=" * 72)
    print("METROMART - AWS S3 DATA LAKE SIMULATION")
    print("=" * 72)
    print("Run ID:", run_id)
    print("Start Time:", started.isoformat())
    print("=" * 72)

    try:
        for filename, source in SOURCES.items():

            path = INPUT / filename

            if not path.exists():
                raise FileNotFoundError(path)

            content = path.read_bytes()
            checksum = calculate_checksum(content)
            records = count_records(path)

            now = datetime.now(timezone.utc)
            arrival = now.isoformat()
            date = now.date().isoformat()

            with connection:
                connection.execute("BEGIN IMMEDIATE")

                existing = connection.execute("""
                    SELECT object_key
                    FROM ingestion_ledger
                    WHERE source = ? AND checksum = ?
                """, (source, checksum)).fetchone()

                if existing:
                    object_key = existing[0]
                    original = ROOT / object_key

                    if (
                        not original.exists()
                        or calculate_checksum(
                            original.read_bytes()
                        ) != checksum
                    ):
                        raise RuntimeError(
                            f"Raw integrity failure: {filename}"
                        )

                    status = "DUPLICATE_SKIPPED"

                else:
                    partition = (
                        RAW
                        / f"source={source}"
                        / f"ingest_date={date}"
                        / f"run_id={run_id}"
                    )

                    partition.mkdir(
                        parents=True, exist_ok=True
                    )

                    destination = partition / filename

                    with destination.open("xb") as output:
                        output.write(content)

                    if calculate_checksum(
                        destination.read_bytes()
                    ) != checksum:
                        raise RuntimeError(
                            f"Checksum failure: {filename}"
                        )

                    object_key = str(
                        destination.relative_to(ROOT)
                    )

                    status = "LANDED"

                    connection.execute("""
                        INSERT INTO ingestion_ledger (
                            run_id, source, file_name,
                            object_key, checksum, arrival_time,
                            record_count, file_size_bytes,
                            status
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (
                        run_id, source, filename,
                        object_key, checksum, arrival,
                        records, len(content), status
                    ))

                    new_records += records

                connection.execute("""
                    INSERT INTO arrival_history (
                        run_id, source, file_name,
                        checksum, arrival_time, status
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    run_id, source, filename,
                    checksum, arrival, status
                ))

            counts[status] += 1

            results.append({
                "source": source,
                "file_name": filename,
                "records": records,
                "status": status,
                "object_key": object_key
            })

            print(
                f"{filename:26} "
                f"{records:8,} rows  {status}"
            )

        export_table(
            connection,
            "ingestion_ledger",
            LOGS / "ingestion_ledger.csv"
        )

        export_table(
            connection,
            "arrival_history",
            LOGS / "arrival_history.csv"
        )

        total = connection.execute("""
            SELECT COALESCE(SUM(record_count), 0)
            FROM ingestion_ledger
        """).fetchone()[0]

        finished = datetime.now(timezone.utc)

        summary = {
            "run_id": run_id,
            "start_time": started.isoformat(),
            "end_time": finished.isoformat(),
            "duration_seconds": round(
                (finished - started).total_seconds(), 3
            ),
            "files_checked": len(results),
            "files_landed": counts["LANDED"],
            "duplicates_skipped": counts["DUPLICATE_SKIPPED"],
            "new_records": new_records,
            "total_raw_records": total,
            "status": "SUCCESS",
            "files": results
        }

        evidence_file = (
            EVIDENCE / f"{run_id}_raw_ingestion.json"
        )

        evidence_file.write_text(
            json.dumps(summary, indent=2),
            encoding="utf-8"
        )

        print("=" * 72)
        print("INGESTION SUMMARY")
        print("=" * 72)
        print("Files Checked       :", len(results))
        print("Files Landed        :", counts["LANDED"])
        print(
            "Duplicates Skipped  :",
            counts["DUPLICATE_SKIPPED"]
        )
        print(f"New Records         : {new_records:,}")
        print(f"Total Raw Records   : {total:,}")
        print("Raw Integrity       : PASSED")
        print("Ingestion Status    : SUCCESS")
        print("=" * 72)

        return summary

    finally:
        connection.close()


if __name__ == "__main__":
    run_ingestion()
