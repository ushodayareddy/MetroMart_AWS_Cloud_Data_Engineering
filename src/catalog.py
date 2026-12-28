"""Read-only local registration. Only the explicit preview reads original inputs."""
import csv
import hashlib
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
FIELDS = {
    "orders": "order_id customer_id product_id channel order_timestamp quantity unit_price discount order_status",
    "payments": "payment_id order_id payment_timestamp payment_amount payment_status",
    "customers": "customer_id city",
    "inventory": "event_id product_id event_timestamp location_id stock_change event_type",
    "deliveries": "event_id order_id event_timestamp delivery_status location_id",
}
INPUT = dict(orders="orders_batch", payments="payments_batch", customers="customer_master",
             inventory="inventory_events", deliveries="delivery_events")
OPS = {
    "source": ("source", "dataset", "table_name"),
    "run_id": ("run_id", "pipeline_run_id"),
    "processed_at": ("end_time", "ended_at", "processed_at", "processing_timestamp", "end_timestamp", "run_timestamp"),
    "latest_event": ("latest_event", "max_event_time_utc", "latest_event_time", "max_event_time", "latest_source_timestamp"),
    "total": ("input_count", "source_rows", "total_records", "input_records", "total_count", "input_rows"),
    "accepted": ("accepted_count", "accepted", "accepted_records", "output_count", "valid_records", "accepted_rows"),
    "rejected": ("rejected_count", "rejected", "rejected_records", "rejected_rows"),
    "duplicates": ("duplicate_count", "duplicate_rows", "duplicate_records", "duplicates"),
    "status": ("status", "run_status", "pipeline_status"),
}


def literal(path):
    return "'" + str(path).replace("'", "''") + "'"


def check_inputs(root):
    manifest = json.loads((root / "config/input_manifest.json").read_text())
    counts = {}
    for name, meta in manifest.items():
        path = root / "data/input" / name
        with path.open() as f:
            count = sum(1 for _ in f) - int(path.suffix == ".csv")
        if count != meta["rows"] or hashlib.sha256(path.read_bytes()).hexdigest() != meta["sha256"]:
            raise ValueError(f"Input manifest mismatch for {name}")
        counts[name] = count
    return counts


def register_ops(db, name, file):
    """Unknown metrics stay NULL. Never expose error messages or arbitrary columns."""
    columns = {}
    orchestration = name == "runs" and file.name == "orchestration_run_log.csv"
    if file.exists() and file.stat().st_size:
        with file.open(encoding="utf-8-sig") as f:
            columns = {s.lower() for s in next(csv.reader(f))}
        source_ok = "mode" in columns if orchestration else columns.intersection(OPS["source"])
        if not source_ok or not columns.intersection(OPS["run_id"]):
            raise ValueError(f"{name} needs source and run_id to attribute metrics")
    projections = []
    for field, aliases in OPS.items():
        col = next((f'"{s}"' for s in aliases if s in columns), "NULL")
        if orchestration and field == "source" and columns:
            expr = """'orchestrator/' || lower(nullif(trim("mode"),''))"""
        elif field in ("total", "accepted", "rejected", "duplicates"):
            expr = f"case when regexp_full_match({col}, '[0-9]+') then try_cast({col} as bigint) end"
        elif field in ("processed_at", "latest_event"):
            expr = f"try_cast({col} as timestamptz)"
        else:
            expr = f"cast({col} as varchar)"
            if field == "source":
                expr = f"lower({expr})"
            if field == "status":
                expr = f"upper({expr})"
        projections.append(f"{expr} as {field}")
    source = f"from read_csv({literal(file)}, header=true, all_varchar=true)" if columns else "where false"
    db.execute(f"create table {name} as select {', '.join(projections)} {source}")
    if db.execute(f"""select count(*) from (
        select source,run_id from {name} group by all
        having count(*)>1 or source is null or run_id is null)""").fetchone()[0]:
        raise ValueError(f"{name} requires one row per source and run")


def register(db, root=ROOT, mode="curated"):
    root = Path(root)
    if mode not in {"batch", "preview", "curated"}:
        raise ValueError("Use batch, preview or curated")
    journal = root / "checkpoints/jyosthna_publish_journal.json"
    if mode == "curated" and journal.exists():
        raise ValueError("Curated publication in progress. Retry after the producer finishes.")
    db.execute("set timezone='UTC'")
    info = {"mode": mode, "tables": {}, "missing": []}
    if mode != "curated":
        info["source_counts"] = check_inputs(root)
    for name, fields in FIELDS.items():
        folder = root / "data/curated" / name
        if mode == "curated":
            if not any(folder.rglob("*.parquet")):
                raise FileNotFoundError(f"Waiting for data/curated/{name}/**/*.parquet")
            source = f"read_parquet({literal(folder / '**/*.parquet')}, hive_partitioning=true, union_by_name=true)"
        else:
            path = root / "data/input" / (INPUT[name] + ".csv")
            source = f"read_csv({literal(path)}, header=true, all_varchar=true)"
        cols = {row[0].lower() for row in db.execute(f"describe select * from {source}").fetchall()}
        missing = set(fields.split()) - cols
        if missing:
            raise ValueError(f"{name} missing {sorted(missing)}")
        query = f"select {fields.replace(' ', ',')} from {source}"
        if mode == "preview" and name in ("orders", "payments"):
            stream = literal(root / "data/input/stream_events.json")
            payload = ", ".join("payload." + field for field in fields.split())
            query += f""" union all select {payload} from read_json_auto({stream}, sample_size=-1)
                         where event_type='{name[:-1]}'"""
        values = []
        for col in fields.split():
            kind = "varchar"
            if col.endswith("_timestamp"):
                kind = "timestamptz"
            if col in ("quantity", "stock_change"):
                kind = "bigint"
            if col in ("discount", "unit_price", "payment_amount"):
                kind = "decimal(18,2)"
            expr = f"cast({col} as {kind})"
            if col in {"channel", "order_status", "delivery_status", "payment_status", "event_type"}:
                expr = f"upper(trim({expr}))"
            values.append(f"{expr} as {col}")
        db.execute(f"create table {name} as select {', '.join(values)} from ({query})")
        key = fields.split()[0]
        if db.execute(f"select count(*)-count(distinct {key}) from {name}").fetchone()[0]:
            raise ValueError(f"Duplicate or null {name}.{key} at team grain")
        if db.execute(f"select count(*) from {name} where " +
                      " or ".join(f"{s} is null" for s in fields.split())).fetchone()[0]:
            raise ValueError(f"Missing required values in {name}")
    ops = {"quality": root / "outputs/quality/quality_summary.csv", "runs": root / "logs/run_log.csv"}
    central = root / "logs/orchestration_run_log.csv"
    if mode == "curated" and central.is_file() and central.stat().st_size:
        ops["runs"] = central
        info["run_log"] = str(central.relative_to(root))
    if mode != "curated":
        ops = {"quality": root / "outputs/quality/preview-unused.csv",
               "runs": root / "Evidence/Shreya/recovery_sample.csv"}
    for name, file in ops.items():
        if not file.is_file() or not file.stat().st_size:
            info["missing"].append(name)
        register_ops(db, name, file)
    db.execute("""create view sales as
        select order_id, product_id, channel, order_timestamp, order_timestamp::date as sale_date,
               coalesce(city,'Unknown') as city, quantity, quantity*unit_price as gross,
               quantity*unit_price-discount as net
        from orders left join customers using(customer_id) where order_status='CONFIRMED'""")
    for name in [*FIELDS, *ops, "sales"]:
        info["tables"][name] = dict(
            rows=db.execute(f"select count(*) from {name}").fetchone()[0],
            schema={r[0]: r[1] for r in db.execute(f"describe {name}").fetchall()})
    return info
