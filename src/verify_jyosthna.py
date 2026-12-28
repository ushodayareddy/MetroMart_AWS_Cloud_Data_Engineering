"""Independent baseline validation against the original team CSV/NDJSON, no Spark."""
import argparse,csv,hashlib,json
from decimal import Decimal
from pathlib import Path
from collections import Counter,defaultdict
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from src.publish_curated import DATASET_DIRS
from src.jyosthna_lock import repository_lock

def verify(root):
    with repository_lock(root):
        root=Path(root).resolve()
        if (root/"checkpoints/jyosthna_publish_journal.json").exists():
            raise RuntimeError("Unfinished publication; run recovery before verifying")
        return _verify_locked(root)

def _verify_locked(root):
    state=json.loads((root/"checkpoints/jyosthna_stream_checkpoint.json").read_text(encoding="utf-8"))
    report=state["published_run"]
    assert report["status"]=="PASS"
    manifest=json.loads((root/"config/input_manifest.json").read_text(encoding="utf-8"))
    for name,meta in manifest.items():
        assert hashlib.sha256((root/"data/input"/name).read_bytes()).hexdigest()==meta["sha256"],name
        assert report["input_hashes"][name]==meta["sha256"],name
    print("PASS all six input SHA-256 hashes match the team manifest")
    curated=root/report["curated_path"]
    keys={"customers":"customer_id","orders":"order_id","payments":"payment_id","inventory_events":"event_id","delivery_events":"event_id","stream_events":"event_id"}
    frames={name:ds.dataset(curated/DATASET_DIRS[name],format="parquet",partitioning="hive").to_table().to_pylist() for name in keys}
    expected={"customers":5000,"orders":28000,"payments":27000,"inventory_events":8000,"delivery_events":20000,"stream_events":6000}
    for name,rows in frames.items():
        assert len(rows)==expected[name],(name,len(rows))
        assert len({r[keys[name]] for r in rows})==len(rows),name
        for part in (curated/DATASET_DIRS[name]).rglob("*.parquet"):
            md=pq.ParquetFile(part).metadata
            assert all(md.row_group(i).column(j).compression=="SNAPPY" for i in range(md.num_row_groups) for j in range(md.num_columns)),part
        print(f"PASS {name}: {len(rows)} rows, unique business/event keys, Snappy")
    assert "email" not in frames["customers"][0]
    print("PASS curated customer email excluded")
    with (root/"outputs/quality/quality_summary.csv").open(encoding="utf-8",newline="") as file:
        quality=list(csv.DictReader(file))
    assert len(quality)==5
    assert {row["dataset"] for row in quality}=={"customers","orders","payments","inventory","deliveries"}
    assert {row["run_id"] for row in quality}=={report["run_id"]}
    assert all(int(row["source_rows"])==int(row["accepted"])+int(row["rejected"]) for row in quality)
    assert sum(int(row["accepted"]) for row in quality)==88000
    print("PASS required quality_summary.csv: five reconciled datasets, 88,000 accepted")

    src=root/"data/input"
    def read(name):
        with (src/name).open(encoding="utf-8-sig",newline="") as f:return list(csv.DictReader(f))
    order_data=read("orders_batch.csv")
    with (src/"stream_events.json").open(encoding="utf-8") as f:stream=[json.loads(line) for line in f]
    assert len(stream)==state["last_line"]==6000
    assert {r["event_id"] for r in stream}=={r["event_id"] for r in frames["stream_events"]}
    assert {r["event_id"]:r["payload"] for r in stream} == {r["event_id"]:json.loads(r["payload_json"]) for r in frames["stream_events"]}
    print("PASS complete contract-approved stream payload preserved")
    order_data += [e["payload"] for e in stream if e["event_type"]=="order"]
    controls={r["order_id"]:(Decimal(str(r["quantity"]))*Decimal(str(r["unit_price"])),Decimal(str(r["discount"]))) for r in order_data}
    orders={r["order_id"]:r for r in frames["orders"]}
    assert set(controls)==set(orders)
    assert all(orders[k]["gross_amount"]==gross and orders[k]["net_amount"]==gross-discount for k,(gross,discount) in controls.items())
    net=sum(gross-disc for gross,disc in controls.values())
    assert net==Decimal(report["net_amount"])
    print("PASS exact source-to-curated net sales",net)
    sums=defaultdict(Decimal)
    for r in frames["payments"]:
        if r["payment_status"]=="SUCCESS":sums[r["order_id"]]+=r["payment_amount"]
    metrics={"unmatched_payments":len(set(sums)-set(orders)),"unpaid_orders":len(set(orders)-set(sums)),
             "amount_mismatch":sum(sums[k]!=orders[k]["net_amount"] for k in set(sums)&set(orders)),
             "missing_deliveries":len(set(orders)-{r["order_id"] for r in frames["delivery_events"]})}
    assert metrics=={"unmatched_payments":10,"unpaid_orders":1010,"amount_mismatch":20,"missing_deliveries":8000},metrics
    print("PASS reconciliation",metrics)
    late={r["event_id"] for r in frames["stream_events"] if r["late"]}
    assert late=={"S3000","S5000"},late
    assert all(r["rejected"]==r["duplicate_rows"]==0 for r in report["quality"])
    print("PASS 2 late records retained; baseline zero rejects and duplicate rows")
    print("ALL INDEPENDENT BASELINE CHECKS PASSED")

if __name__=="__main__":
    parser=argparse.ArgumentParser(); parser.add_argument("--root",default=".")
    verify(parser.parse_args().root)
