"""Run with python -m src.analytics [--mode preview|batch|curated]."""
import argparse
import json
import statistics
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from src.catalog import ROOT, literal, register

REPORTS = ["daily_sales", "top_products", "reconciliation", "movement", "ageing", "freshness"]


def build(db, start=None, end=None, channel=None, city=None, product=None):
    terms = []
    for column, op, value in [("sale_date", ">=", start), ("sale_date", "<=", end),
                              ("channel", "=", channel), ("city", "=", city),
                              ("product_id", "=", product)]:
        if value is not None:
            terms.append(f"{column} {op} {literal(value)}")
    db.execute("create view selected as select * from sales where " + (" and ".join(terms) or "true"))
    db.execute((ROOT / "sql/analytics_queries.sql").read_text())


def metrics(db):
    row = db.execute("""
        with runs_by_id as (
            select run_id, bool_and(status in ('SUCCESS','SUCCEEDED','COMPLETED')) as ok
            from freshness where status in ('SUCCESS','SUCCEEDED','COMPLETED','FAILED','FAILURE')
            group by run_id
        ), quality_counts as (
            select sum(rejected) as bad,sum(total) as n from freshness
            where rejected<=total and total>0
        )
        select (select coalesce(sum(net),0) from selected) as net_sales,
               (select count(distinct order_id) from selected) as orders,
               (select count(*) from customers) as customers,
               (select count(*) from reconciliation where outcome='UNPAID') as unpaid,
               (select coalesce(sum(attempts),0) from reconciliation where outcome='UNMATCHED') as unmatched,
               (select count(*) from reconciliation where outcome in ('PARTIAL','OVERPAID')) as mismatches,
               (select count(*) from ageing where delivery_status='MISSING') as missing,
               (select round(100.0*bad/nullif(n,0),3) from quality_counts) as rejection_pct,
               (select round(100.0*avg(ok::int),2) from runs_by_id) as success_pct
    """)
    keys = [f[0] for f in row.description]
    return dict(zip(keys, row.fetchone()))


def file_stats(folder):
    files = list(folder.rglob("*.parquet"))
    sizes = [p.stat().st_size for p in files]
    if not files:
        return {"files": 0}
    return dict(files=len(files), partitions=len({p.parent for p in files}),
                bytes=sum(sizes), min_bytes=min(sizes), median_bytes=statistics.median(sizes),
                mean_bytes=round(statistics.mean(sizes)), max_bytes=max(sizes),
                below_1_MiB=sum(s < 1048576 for s in sizes))


def benchmark(db):
    """Same sales rows and predicate, isolated file layouts. Size proxies only."""
    if not db.execute("select count(*) from sales").fetchone()[0]:
        return {"status": "no confirmed sales"}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        day = db.execute("select min(sale_date) from sales").fetchone()[0]
        for path, options in [("sales.csv", "format csv,header"), ("days", "format parquet,compression zstd,partition_by(sale_date)")]:
            db.execute(f"copy sales to {literal(root/path)} ({options})")
        folder = root / "days"
        sources = {"csv": f"read_csv({literal(root/'sales.csv')}, types={{'net':'DECIMAL(18,2)'}})",
                   "parquet": f"read_parquet({literal(folder/'**/*.parquet')}, hive_partitioning=true)"}
        stats = {"all_days": file_stats(folder), "matching_day": file_stats(folder/f"sale_date={day}"),
                 "csv_bytes": (root / "sales.csv").stat().st_size, "day": str(day)}
        for kind, source in sources.items():
            samples = []
            for _ in range(5):
                t = time.perf_counter()
                result = db.execute(f"select sum(net) from {source} where sale_date={literal(day)}").fetchone()[0]
                samples.append((time.perf_counter() - t) * 1000)
            stats[kind] = dict(median_ms=round(statistics.median(samples), 3), net=str(result))
        if stats["csv"]["net"] != stats["parquet"]["net"]:
            raise ValueError("Benchmark totals disagree")
        return stats


def run(mode="curated", root=ROOT, destination=None):
    dest = Path(destination or (root / "outputs" if mode == "curated" else root / "Evidence/Shreya" / mode))
    with duckdb.connect() as db:
        info = register(db, root, mode)
        build(db)
        info["utc"] = datetime.now(timezone.utc).isoformat()
        info["kpis"] = metrics(db)
        info["experiment"] = benchmark(db)
        info["curated_files"] = {n: file_stats(root / "data/curated" / n)
                                 for n in ("orders", "payments", "customers", "inventory", "deliveries")}
        for view in REPORTS:
            folder = dest / ("reconciliation" if view == "reconciliation" else "analytics")
            folder.mkdir(exist_ok=True, parents=True)
            db.execute(f"copy {view} to {literal(folder/(view+'.csv'))} (format csv, header)")
        db.execute(f"""copy (select outcome, count(*) as order_keys, sum(attempts) as attempts,
                     sum(due) as due, sum(paid) as paid, sum(difference) as difference
                     from reconciliation group by outcome order by outcome)
                     to {literal(dest/'reconciliation/summary.csv')} (format csv, header)""")
        (dest / "analytics/catalog.json").write_text(json.dumps(info, indent=2, default=str)+"\n")
        return info


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["curated", "preview", "batch"], default="curated")
    try:
        print(json.dumps(run(parser.parse_args().mode), indent=2, default=str))
    except (FileNotFoundError, ValueError, duckdb.Error) as error:
        raise SystemExit(str(error) if not isinstance(error, duckdb.Error)
                         else "Check file formats and required column types. Data values withheld.")
