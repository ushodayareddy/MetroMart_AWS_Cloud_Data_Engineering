import csv
import json
from collections import defaultdict
from decimal import Decimal

import duckdb
import pytest

from src.analytics import REPORTS, build, metrics, run
from src.catalog import FIELDS, ROOT, literal, register


@pytest.fixture
def db():
    with duckdb.connect() as conn:
        yield conn


def independent():
    """No SQL. Recompute from the original CSVs and JSON using Python Decimal."""
    data = ROOT / "data/input"
    orders, paid, delivered = {}, defaultdict(Decimal), set()

    def record(row):
        key = row["order_id"]
        if row.get("order_status") == "CONFIRMED":
            orders[key] = Decimal(row["quantity"]) * Decimal(row["unit_price"]) - Decimal(row["discount"])
        if row.get("payment_status") == "SUCCESS":
            paid[key] += Decimal(row["payment_amount"])
        if row.get("delivery_status"):
            delivered.add(key)

    for file in ("orders_batch", "payments_batch", "delivery_events"):
        with (data / (file + ".csv")).open() as f:
            for row in csv.DictReader(f):
                record(row)
    with (data / "stream_events.json").open() as f:
        for line in f:
            record(json.loads(line)["payload"])
    return dict(orders=len(orders), net_sales=sum(orders.values()), unpaid=len(orders.keys()-paid.keys()),
                unmatched=len(paid.keys()-orders.keys()), missing=len(orders.keys()-delivered),
                mismatches=sum(orders[k] != paid[k] for k in orders.keys() & paid.keys()))


def test_independent_totals_and_safe_exports(tmp_path):
    info = run("preview", destination=tmp_path)
    assert independent().items() <= info["kpis"].items()
    assert info["tables"]["customers"]["schema"].keys() == {"customer_id", "city"}
    assert len(list(tmp_path.rglob("*.csv"))) == 7
    for file in tmp_path.rglob("*.csv"):
        text = file.read_text().lower()
        assert "@" not in text and "email" not in text and "customer_id" not in text


def test_batch_contract_and_ranks(db):
    register(db, mode="batch")
    build(db)
    assert metrics(db)["missing"] == 5000
    for rank in ("unit_rank", "sales_rank"):
        assert db.execute(f"select count(*) from top_products where {rank}<=10").fetchone()[0] == 10
    assert db.execute("select sum(net_sales) from daily_sales").fetchone()[0] == metrics(db)["net_sales"]
    assert db.execute("select sum(net_change) from movement").fetchone() == db.execute("select sum(stock_change) from inventory").fetchone()


def test_splits_failures_and_latest_delivery(db):
    register(db, mode="batch")
    for name in FIELDS:
        db.execute(f"delete from {name}")
    db.execute("""insert into orders select id,'C','P','WEB','2026-12-01',2,5.25,0.50,'CONFIRMED'
                  from (values ('A'),('B'),('C')) t(id)""")
    db.execute("""insert into payments values
        ('1','A','2026-12-01',6.25,'SUCCESS'), ('2','A','2026-12-01',3.75,'SUCCESS'),
        ('3','A','2026-12-01',10,'FAILED'), ('4','B','2026-12-01',3,'SUCCESS'),
        ('5','C','2026-12-01',10,'PENDING'), ('6','X','2026-12-01',1,'SUCCESS')""")
    db.execute("""insert into deliveries values ('1','A','2026-12-02','IN_TRANSIT','L'),
                  ('2','A','2026-12-03','DELIVERED','L')""")
    build(db)
    assert db.execute("select outcome from reconciliation order by order_id").fetchall() == [
        ("MATCHED",), ("PARTIAL",), ("UNPAID",), ("UNMATCHED",)]
    assert db.execute("select due,paid,attempts,failed from reconciliation where order_id='A'").fetchone() == (10,10,3,1)
    assert db.execute("select count(*),max(age_hours) from ageing").fetchone() == (3,48)
    assert metrics(db)["missing"] == 2
    assert metrics(db)["net_sales"] == 30


def test_no_curated_fallback(db, tmp_path):
    with pytest.raises(FileNotFoundError):
        register(db, tmp_path)


def test_partitioned_catalog_and_quality(db, tmp_path):
    with duckdb.connect() as data:
        register(data, mode="batch")
        for name in FIELDS:
            folder = tmp_path / "data/curated" / name / "dt=2026-12-01"
            folder.mkdir(parents=True)
            data.execute(f"copy (select * from {name} limit 0) to {literal(folder/'part.parquet')} (format parquet)")
    for folder in ("logs", "outputs/quality"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "logs/run_log.csv").write_text("source,run_id,status,end_time\norders,A,SUCCESS,2026-12-02\norders,B,FAILED,invalid\n")
    (tmp_path / "outputs/quality/quality_summary.csv").write_text(
        "source,run_id,total_records,rejected_records,latest_event_time\norders,A,100,5,2026-12-01\norders,B,0,0,\norders,C,-1,bad,\n")
    register(db, tmp_path)
    build(db)
    assert metrics(db)["orders"] == 0
    assert metrics(db)["success_pct"] == 50
    assert metrics(db)["rejection_pct"] == 5
    assert db.execute("select reject_pct,lag_minutes from freshness order by run_id").fetchall() == [(5,1440),(None,None),(None,None)]
    for view in REPORTS:
        db.execute(f"select * from {view}").fetchall()


def test_team_quality_contract_and_publish_lock(db, tmp_path):
    from src.catalog import register_ops
    quality = tmp_path / "quality_summary.csv"
    quality.write_text(
        "run_id,dataset,source_rows,accepted,rejected,duplicate_rows,max_event_time_utc,ended_at,status\n"
        "XY,orders,100,96,4,2,2026-12-01T02:00:00Z,2026-12-01T02:45:00Z,PASS\n")
    register_ops(db, "quality", quality)
    assert db.execute("""select source,run_id,total,accepted,rejected,duplicates,
                          epoch(processed_at-latest_event)/60,status from quality""").fetchone() == (
        "orders", "XY", 100, 96, 4, 2, 45, "PASS")
    log = tmp_path / "orchestration_run_log.csv"
    log.write_text("run_id,mode,end_time,status,error_summary\nP1,core,2026-12-02,SUCCESS,private\n")
    register_ops(db, "runs", log)
    assert db.execute("select source,run_id,status from runs").fetchall() == [
        ("orchestrator/core", "P1", "SUCCESS")]
    assert "error_summary" not in db.table("runs").columns
    (tmp_path / "checkpoints").mkdir()
    (tmp_path / "checkpoints/jyosthna_publish_journal.json").write_text("{}")
    with pytest.raises(ValueError, match="publication"):
        register(db, tmp_path)
