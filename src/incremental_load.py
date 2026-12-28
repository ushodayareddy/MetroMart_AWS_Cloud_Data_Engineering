from pathlib import Path
from datetime import datetime, timedelta, timezone
import sqlite3
import json
import argparse
import uuid

ROOT = Path(__file__).resolve().parents[1]

INPUT = ROOT / "data/input/stream_events.json"
DB = ROOT / "checkpoints/incremental.db"
EVIDENCE = ROOT / "Evidence/Ushodaya"

EVIDENCE.mkdir(parents=True, exist_ok=True)
DB.parent.mkdir(parents=True, exist_ok=True)

WATERMARK_DELAY = timedelta(minutes=15)
LOOKBACK = timedelta(hours=24)


def parse_time(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    ).astimezone(timezone.utc)


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT,
            event_time TEXT,
            ingestion_time TEXT,
            event_hour TEXT,
            is_late INTEGER,
            payload TEXT
        );

        CREATE TABLE IF NOT EXISTS state (
            key TEXT PRIMARY KEY,
            value TEXT
        );

        CREATE TABLE IF NOT EXISTS hourly_summary (
            event_hour TEXT PRIMARY KEY,
            event_count INTEGER,
            order_count INTEGER,
            payment_count INTEGER
        );

        CREATE TABLE IF NOT EXISTS backfill_queue (
            event_id TEXT PRIMARY KEY,
            reason TEXT,
            event_json TEXT
        );
    """)


def get_state(conn, key, default=None):
    row = conn.execute(
        "SELECT value FROM state WHERE key=?",
        (key,)
    ).fetchone()

    return row[0] if row else default


def set_state(conn, key, value):
    conn.execute(
        "INSERT OR REPLACE INTO state VALUES (?, ?)",
        (key, str(value))
    )


def process(batch):

    run_id = "INC_" + uuid.uuid4().hex[:12]

    conn = sqlite3.connect(DB)
    initialize(conn)

    inserted = 0
    duplicates = 0
    late = 0
    deferred = 0
    scanned = 0

    affected_hours = set()
    late_ids = []

    with conn:

        offset = int(get_state(conn, "offset", 0))
        previous_offset = offset

        maximum = get_state(conn, "max_event_time")

        max_time = parse_time(maximum) if maximum else None

        if batch == "1":
            end = 3000
            start = offset
        elif batch == "2":
            if offset < 3000:
                raise RuntimeError("Complete batch 1 first")
            start = offset
            end = 6000
        else:
            start = 0
            end = 6000

        print("=" * 68)
        print("METROMART - INCREMENTAL EVENT PROCESSING")
        print("=" * 68)
        print("Run ID:", run_id)
        print("Batch:", batch)
        print("Previous checkpoint:", previous_offset)

        with INPUT.open(encoding="utf-8") as file:

            for index, line in enumerate(file):

                if index < start:
                    continue

                if index >= end:
                    break

                event = json.loads(line)
                scanned += 1

                event_id = event["event_id"]
                event_time = parse_time(event["event_time"])

                ingestion_time = parse_time(
                    event["ingestion_time"]
                )

                existing = conn.execute("""
                    SELECT event_id FROM events
                    WHERE event_id=?
                    UNION ALL
                    SELECT event_id FROM backfill_queue
                    WHERE event_id=?
                """, (event_id, event_id)).fetchone()

                if existing:
                    duplicates += 1
                    continue

                watermark = (
                    max_time - WATERMARK_DELAY
                    if max_time else None
                )

                is_late = (
                    watermark is not None
                    and event_time < watermark
                )

                if is_late and event_time < max_time - LOOKBACK:

                    conn.execute("""
                        INSERT INTO backfill_queue
                        VALUES (?, ?, ?)
                    """, (
                        event_id,
                        "Outside 24-hour lookback",
                        json.dumps(event)
                    ))

                    deferred += 1
                    continue

                if is_late:
                    late += 1
                    late_ids.append(event_id)

                hour = event_time.replace(
                    minute=0,
                    second=0,
                    microsecond=0
                ).isoformat()

                conn.execute("""
                    INSERT INTO events VALUES
                    (?, ?, ?, ?, ?, ?, ?)
                """, (
                    event_id,
                    event["event_type"],
                    event_time.isoformat(),
                    ingestion_time.isoformat(),
                    hour,
                    int(is_late),
                    json.dumps(event["payload"])
                ))

                affected_hours.add(hour)
                inserted += 1

                if max_time is None or event_time > max_time:
                    max_time = event_time

        for hour in sorted(affected_hours):

            conn.execute("""
                INSERT OR REPLACE INTO hourly_summary
                SELECT
                    event_hour,
                    COUNT(*),
                    SUM(CASE WHEN event_type='order'
                        THEN 1 ELSE 0 END),
                    SUM(CASE WHEN event_type='payment'
                        THEN 1 ELSE 0 END)
                FROM events
                WHERE event_hour=?
                GROUP BY event_hour
            """, (hour,))

        if batch != "replay":
            offset = max(previous_offset, start + scanned)
            set_state(conn, "offset", offset)

        if max_time:
            set_state(
                conn,
                "max_event_time",
                max_time.isoformat()
            )

        total = conn.execute(
            "SELECT COUNT(*) FROM events"
        ).fetchone()[0]

        total_late = conn.execute(
            "SELECT COUNT(*) FROM events WHERE is_late=1"
        ).fetchone()[0]

        aggregate_total = conn.execute("""
            SELECT COALESCE(SUM(event_count), 0)
            FROM hourly_summary
        """).fetchone()[0]

        if aggregate_total != total:
            raise RuntimeError("Hourly reconciliation failed")

    watermark_value = (
        (max_time - WATERMARK_DELAY).isoformat()
        if max_time else None
    )

    report = {
        "run_id": run_id,
        "batch": batch,
        "previous_checkpoint": previous_offset,
        "current_checkpoint": offset,
        "events_scanned": scanned,
        "new_events": inserted,
        "duplicates_skipped": duplicates,
        "late_events_processed": late,
        "late_event_ids": late_ids,
        "deferred_events": deferred,
        "total_unique_events": total,
        "total_late_events": total_late,
        "watermark": watermark_value,
        "affected_hours": sorted(affected_hours),
        "hourly_reconciliation": "PASSED"
    }

    destination = EVIDENCE / f"{run_id}_incremental.json"

    destination.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )

    print("-" * 68)
    print("Events Scanned       :", scanned)
    print("New Events           :", inserted)
    print("Duplicates Skipped   :", duplicates)
    print("Late Events Processed:", late)
    print("Late Event IDs       :", late_ids)
    print("Deferred Events      :", deferred)
    print("Current Checkpoint   :", offset)
    print("Total Unique Events  :", total)
    print("Total Late Events    :", total_late)
    print("Current Watermark    :", watermark_value)
    print("Updated Time Windows :", len(affected_hours))
    print("Hourly Reconciliation: PASSED")
    print("Execution Status     : SUCCESS")
    print("=" * 68)

    conn.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch",
        required=True,
        choices=["1", "2", "replay"]
    )

    args = parser.parse_args()

    process(args.batch)
