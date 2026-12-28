"""Actual controlled fixture tests (never alter shared input). Run at repository root."""
import csv
import hashlib
import json
import os
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from src.batch_ingestion import read_csv,load_contract,digest,atomic_json
from src.stream_ingestion import process_stream
from src.data_quality import validate,audit_rejects
from src.transformation import spark_session
from src.parquet_writer import write_parquet
from src.publish_curated import DATASET_DIRS,publish

ROOT=Path(__file__).resolve().parents[1]
CONTRACT=load_contract(ROOT)
ORDER=CONTRACT["datasets"]["orders"]
def order(key="T1",**overrides):
    obj={"order_id":key,"customer_id":"C1","product_id":"P1","channel":"web",
         "order_timestamp":"2026-12-01T00:00:00+00:00","quantity":"2","unit_price":"100.25",
         "discount":"0.50","order_status":"CONFIRMED"}
    obj.update(overrides);return obj
def staged(obj,line):
    return {**obj,"_source":"fixture","_row_number":line,"_raw":json.dumps(obj)}
def event(id="E1",minute="00:00",arrival="00:01",**kw):
    et=f"2026-12-02T{minute}:00+00:00"
    it=f"2026-12-02T{arrival}:00+00:00"
    p=order(key="T"+id,order_timestamp=et)
    out={"event_id":id,"event_type":"order","event_time":et,"ingestion_time":it,"payload":p}
    out.update(kw);return out

class ContractStreamTests(unittest.TestCase):
    def test_01_approved_schema_evolution(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"orders.csv";o=order();o["qty"]=o.pop("quantity")
            with p.open("w",newline="") as f:
                w=csv.DictWriter(f,list(o));w.writeheader();w.writerow(o)
            rows,bad,summary=read_csv(p,"orders",ORDER)
            self.assertEqual((rows[0]["quantity"],len(bad),summary["status"]),("2",0,"COMPATIBLE_EVOLUTION"))
    def test_02_incompatible_schema_quarantine(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"orders.csv";o=order();o["mystery_qty"]=o.pop("quantity")
            with p.open("w",newline="") as f:
                w=csv.DictWriter(f,list(o));w.writeheader();w.writerow(o)
            rows,bad,summary=read_csv(p,"orders",ORDER)
            self.assertEqual((len(rows),len(bad),summary["status"]),(0,1,"QUARANTINED"))
            self.assertIn("quantity",summary["missing"])
    def test_03_stream_replay_duplicate_late_bad_checkpoint(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json"
            before=event("E1","02:00","02:01")
            late=event("E2","00:00","02:02")
            invalid=event("E3",event_time="not-a-date")
            unknown=event("E4",event_type="unknown")
            missing=event("E5",event_id="")
            p.write_text("\n".join([json.dumps(before),json.dumps(late),json.dumps(before),"{bad-json",json.dumps(invalid),json.dumps(unknown),json.dumps(missing)])+"\n",encoding="utf-8")
            result=process_stream(p,CONTRACT)
            self.assertEqual((result["last_line"],len(result["accepted"]),len(result["rejected"])),(7,2,5))
            self.assertEqual([e["event_id"] for e in result["late_events"]],["E2"])
            self.assertEqual({x["reason"] for x in result["rejected"]},{"DUPLICATE_EVENT_ID","MALFORMED_JSON","INVALID_EVENT_TIMESTAMP","UNKNOWN_EVENT_TYPE","MISSING_EVENT_ID"})
            again=process_stream(p,CONTRACT,result)
            self.assertEqual((again["new_lines"],again["accepted"],again["rejected"]),(0,result["accepted"],result["rejected"]))
            with p.open("a",encoding="utf-8") as f:f.write(json.dumps(event("E6","02:03","02:04"))+"\n")
            appended=process_stream(p,CONTRACT,result)
            self.assertEqual((appended["new_lines"],len(appended["accepted"])),(1,3))
            p.write_text("changed\n",encoding="utf-8")
            with self.assertRaises(ValueError):process_stream(p,CONTRACT,result)
    def test_04_beyond_lookback_and_conflict(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json";a=event("E1","02:00","02:01");b=deepcopy(a);b["payload"]["quantity"]="3"
            old=event("E2")
            old["event_time"]="2026-11-30T00:00:00+00:00";old["payload"]["order_timestamp"]=old["event_time"]
            p.write_text("\n".join(map(json.dumps,[a,b,old]))+"\n")
            result=process_stream(p,CONTRACT)
            self.assertEqual([e["reason"] for e in result["rejected"]],["CONFLICTING_EVENT_ID","LATE_BEYOND_LOOKBACK"])
            self.assertEqual([(e["event_id"],e["payload"]) for e in result["accepted"]],[("E1",a["payload"])])
            self.assertEqual([e["row_number"] for e in result["rejected"]],[2,3])

    def test_05_canonical_publish_and_rollback(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t)
            generation=root/"generation"
            for k in DATASET_DIRS:
                (generation/k).mkdir(parents=True)
                (generation/k/"marker").write_text("first")
            report={"quality":[{"dataset":k,"accepted":1} for k in list(DATASET_DIRS)[:5]],
                    "started":"start","ended":"end","status":"PASS"}
            first="20261228T100000-aabbccdd";second="20261228T100001-11112222"
            prior={"published_run":{"run_id":first}}
            checkpoint=root/"checkpoints/jyosthna_stream_checkpoint.json"
            calls=[]
            def commit(value):
                calls.append(value["published_run"]["run_id"])
                atomic_json(checkpoint,value)
            next_state={"published_run":{"run_id":second}}
            publish(root,first,generation,report,None,lambda:commit(prior))
            self.assertEqual(json.loads(checkpoint.read_text()),prior)
            self.assertEqual(calls,[first])
            self.assertEqual((root/"data/curated/inventory/marker").read_text(),"first")
            self.assertTrue((root/"outputs/quality/quality_summary.csv").is_file())
            for k in DATASET_DIRS:(generation/k/"marker").write_text("second")
            with self.assertRaisesRegex(RuntimeError,"Controlled publication failure"):
                publish(root,second,generation,report,prior,lambda:commit(next_state),fail_after=3)
            self.assertTrue(all((root/"data/curated"/v/"marker").read_text()=="first" for v in DATASET_DIRS.values()))
            self.assertFalse((root/"checkpoints/jyosthna_publish_journal.json").exists())
            self.assertEqual(json.loads(checkpoint.read_text()),prior)
            self.assertEqual(calls,[first])
            publish(root,second,generation,report,prior,lambda:commit(next_state))
            self.assertEqual(json.loads(checkpoint.read_text()),next_state)
            self.assertEqual(calls,[first,second])
            self.assertTrue(all((root/"data/curated"/v/"marker").read_text()=="second" for v in DATASET_DIRS.values()))

class SparkQualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.spark=spark_session()
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_05_quality_duplicates_and_financial_values(self):
        rows=[order("GOOD"),order("GOOD"),order("Q",quantity="-2"),order("D",order_timestamp="bad"),
              order("M",unit_price="-1"),order("K",customer_id=""),order("S",order_status="ALARM"),
              order("P",unit_price="10.999")]
        accepted,rejected,cached=validate(self.spark,[staged(x,i) for i,x in enumerate(rows)],"orders",ORDER)
        try:
            clean=accepted.collect();rejects=audit_rejects(rejected,"orders")
            self.assertEqual((len(clean),len(rejects)),(1,7))
            self.assertEqual(str(clean[0].gross_amount),"200.50")
            self.assertEqual(str(clean[0].net_amount),"200.00")
            self.assertEqual(clean[0].channel,"WEB")
            codes={code for r in rejects for code in r["reason"].split(";")}
            self.assertTrue({"DUPLICATE_BUSINESS_KEY","NONPOSITIVE_QUANTITY","INVALID_ORDER_TIMESTAMP_TYPE","NEGATIVE_UNIT_PRICE","MISSING_CUSTOMER_ID","INVALID_ORDER_STATUS","INVALID_UNIT_PRICE_TYPE"}.issubset(codes),codes)
            print("\nBAD RECORD EVIDENCE:",[(r["row_number"],r["reason"]) for r in rejects])
        finally:
            for frame in cached:frame.unpersist()
    def test_06_latest_valid_winner(self):
        a=order("SAME");b=order("SAME",order_timestamp="2026-12-02T00:00:00+00:00",quantity="3")
        for pairs in [[a,b],[b,a]]:
            accepted,rejected,cached=validate(self.spark,[staged(x,i) for i,x in enumerate(pairs)],"orders",ORDER)
            try:
                self.assertEqual([(r.order_id,r.quantity) for r in accepted.collect()],[("SAME",3)])
                self.assertEqual([(r["row_number"],r["reason"]) for r in audit_rejects(rejected,"orders")],
                                 [(pairs.index(a),"CONFLICTING_BUSINESS_KEY_SUPERSEDED")])
            finally:
                for frame in cached:frame.unpersist()
    def test_07_customer_key_validation(self):
        known=self.spark.createDataFrame([("C1",)],["customer_id"])
        accepted,rejected,cached=validate(self.spark,[staged(order("GOOD"),1),staged(order("BAD",customer_id="UNKNOWN"),2)],"orders",ORDER,known)
        try:
            self.assertEqual(accepted.count(),1)
            self.assertIn("UNKNOWN_CUSTOMER_ID",audit_rejects(rejected,"orders")[0]["reason"])
        finally:
            for frame in cached:frame.unpersist()
    def test_08_payment_status_amount_and_inventory(self):
        spec=CONTRACT["datasets"]["payments"]
        p={"payment_id":"OK","order_id":"ORPHAN","payment_timestamp":"2026-12-01T00:00:00+00:00","payment_amount":"100.00","payment_status":"SUCCESS","payment_method":"upi"}
        a,r,c=validate(self.spark,[staged(p,1),staged({**p,"payment_id":"BAD","payment_amount":"-1","payment_status":"BOGUS"},2)],"payments",spec)
        try:
            self.assertEqual(a.first().order_id,"ORPHAN")
            self.assertEqual(set(audit_rejects(r,"payments")[0]["reason"].split(";")),{"INVALID_PAYMENT_STATUS","NEGATIVE_PAYMENT_AMOUNT"})
        finally:
            for frame in c:frame.unpersist()
        spec=CONTRACT["datasets"]["inventory_events"]
        i={"event_id":"I1","product_id":"P1","event_timestamp":"2026-12-01T00:00:00+00:00","location_id":"L1","stock_change":"-5","event_type":"OUT"}
        a,r,c=validate(self.spark,[staged(i,1),staged({**i,"event_id":"I2","stock_change":"5"},2)],"inventory_events",spec)
        try:
            self.assertEqual(a.first().stock_change,-5)
            self.assertEqual(audit_rejects(r,"inventory_events")[0]["reason"],"INVALID_STOCK_DIRECTION")
        finally:
            for frame in c:frame.unpersist()
    def test_09_arrow_parquet_type_and_utc(self):
        import pyarrow.dataset as ds
        import pyarrow as pa
        accepted,rejected,cached=validate(self.spark,[staged(order(),1)],"orders",ORDER)
        try:
            with tempfile.TemporaryDirectory() as t:
                path=Path(t)/"orders"
                write_parquet(accepted,path,"arrow")
                tbl=ds.dataset(path,format="parquet",partitioning="hive").to_table()
                self.assertEqual(tbl.num_rows,1)
                self.assertEqual(tbl.schema.field("net_amount").type,pa.decimal128(30,2))
                self.assertEqual(tbl.schema.field("order_timestamp").type,pa.timestamp("us"))
                self.assertEqual(str(tbl["net_amount"][0].as_py()),"200.00")
                self.assertEqual(str(tbl["order_timestamp"][0].as_py()),"2026-12-01 00:00:00")
        finally:
            for frame in cached:frame.unpersist()


class ReviewRegressionTests(unittest.TestCase):
    def test_10_malformed_csv_and_header(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"customer_master.csv"
            p.write_text('customer_id,city,customer_segment,email\n'
                         'C1,"bad"x,Retail,private@example.test\n'
                         'C2,"New\nYork",Retail,keep@example.test\n'
                         'C3,City,Retail,"unfinished@example.test\n',encoding="utf-8",newline="")
            rows,bad,schema=read_csv(p,"customers",CONTRACT["datasets"]["customers"])
            self.assertEqual(schema["status"],"PASS")
            self.assertEqual([(r["customer_id"],r["city"],r["_row_number"]) for r in rows],[("C2","New\nYork",3)])
            self.assertEqual([(r["row_number"],r["reason"]) for r in bad],[(2,"MALFORMED_CSV_RECORD"),(5,"MALFORMED_CSV_RECORD")])
            self.assertNotIn("@example.test",json.dumps(bad))
            p.write_text('"bad"x,city,customer_segment,email\nC2,City,Retail,secret@example.test\n')
            rows,bad,schema=read_csv(p,"customers",CONTRACT["datasets"]["customers"])
            self.assertEqual(rows,[])
            self.assertEqual(schema["status"],"QUARANTINED")
            self.assertEqual(bad[0]["reason"],"MALFORMED_CSV_HEADER")
            self.assertNotIn("secret@example.test",json.dumps(bad))

    def test_11_atomic_raw_failure_and_retry(self):
        from unittest.mock import patch
        from src.batch_ingestion import _atomic_raw
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"raw"/"hash"/"data.csv"
            with patch("src.batch_ingestion.os.fsync",side_effect=OSError("controlled write failure")):
                with self.assertRaises(OSError):
                    _atomic_raw(p,b"original")
            self.assertFalse(p.exists())
            self.assertEqual(list(p.parent.iterdir()),[])
            _atomic_raw(p,b"original")
            self.assertEqual(p.read_bytes(),b"original")
            with self.assertRaises(FileExistsError):
                _atomic_raw(p,b"must not overwrite")
            self.assertEqual(p.read_bytes(),b"original")

    def test_12_manifest_append_and_prefix_integrity(self):
        from src.batch_ingestion import land_sources
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);inp=root/"data/input";inp.mkdir(parents=True)
            manifest={}
            stream_name=CONTRACT["stream"]["file"]
            baseline=(json.dumps(event())+"\n").encode()
            for name in [s["file"] for s in CONTRACT["datasets"].values()]+[stream_name]:
                content=baseline if name==stream_name else b"header\n"
                (inp/name).write_bytes(content)
                manifest[name]={"rows":1,"sha256":digest(content)}
            atomic_json(root/"config/input_manifest.json",manifest)
            snapshots,ledger=land_sources(root,CONTRACT)
            state=process_stream(snapshots[stream_name],CONTRACT)
            new=(json.dumps(event("E2","00:02","00:03"))+"\n").encode()
            (inp/stream_name).write_bytes(baseline+new)
            snapshots,ledger=land_sources(root,CONTRACT,previous=state)
            next_state=process_stream(snapshots[stream_name],CONTRACT,state)
            self.assertEqual([r["event_id"] for r in next_state["accepted"]],["E1","E2"])
            self.assertEqual(next_state["new_lines"],1)
            self.assertEqual(sum(x["disposition"]=="NEW_RAW_LANDING" for x in ledger),1)
            (inp/stream_name).write_bytes(baseline+new.replace(b"E2",b"X2"))
            with self.assertRaisesRegex(ValueError,"prefix changed"):
                land_sources(root,CONTRACT,previous=next_state)
            (inp/stream_name).write_bytes(baseline+new)
            (inp/"orders_batch.csv").write_bytes(b"changed\n")
            with self.assertRaisesRegex(ValueError,"checksum"):
                land_sources(root,CONTRACT,previous=next_state)

    def test_13_partial_stream_record_then_complete(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json"
            a=(json.dumps(event())+"\n").encode()
            b=(json.dumps(event("E2","00:02","00:03"))+"\n").encode()
            p.write_bytes(a+b[:len(b)//2])
            first=process_stream(p,CONTRACT)
            self.assertEqual((first["last_line"],len(first["accepted"]),len(first["rejected"])),(1,1,0))
            self.assertEqual(first["prefix_sha256"],digest(a))
            p.write_bytes(a+b)
            second=process_stream(p,CONTRACT,first)
            self.assertEqual((second["new_lines"],second["last_line"]), (1,2))
            self.assertEqual([e["event_id"] for e in second["accepted"]],["E1","E2"])
            self.assertEqual(process_stream(p,CONTRACT,second)["new_lines"],0)

    def test_14_exact_decimal_infinite_and_undeclared(self):
        from src.stream_ingestion import payload_rows
        from decimal import Decimal
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json"
            e=event("PAY")
            e["event_type"]="payment"
            e["payload"]={"order_id":"T1","payment_id":"P1","payment_timestamp":e["event_time"],
                          "payment_amount":"EXACT","payment_method":"UPI","payment_status":"SUCCESS"}
            valid=json.dumps(e).replace('"EXACT"','100000000000000.01')
            infinite=valid.replace('"PAY"','"INF"').replace('100000000000000.01','1e999')
            extra=event("SECRET");extra["payload"]["credential"]="fixture-secret"
            with_extra=event("ENV");with_extra["credential"]="envelope-secret"
            p.write_text("\n".join([infinite,valid,json.dumps(extra),json.dumps(with_extra),json.dumps(event("E2","00:02","00:03"))])+"\n")
            result=process_stream(p,CONTRACT)
            self.assertEqual([r["event_id"] for r in result["accepted"]],["PAY","E2"])
            self.assertEqual([r["reason"] for r in result["rejected"]],
                             ["MALFORMED_JSON","UNDECLARED_PAYLOAD_FIELDS","UNDECLARED_EVENT_FIELDS"])
            self.assertNotIn("fixture-secret",json.dumps(result))
            self.assertNotIn("envelope-secret",json.dumps(result))
            self.assertEqual(payload_rows(result,CONTRACT)["payments"][0]["payment_amount"],"100000000000000.01")
            self.assertEqual(json.loads(result["accepted"][0]["payload_json"],parse_float=Decimal)["payment_amount"],Decimal("100000000000000.01"))
            saved=json.loads(json.dumps(result))
            self.assertEqual(process_stream(p,CONTRACT,saved)["accepted"],result["accepted"])

    def test_15_rejected_id_stays_reserved_and_legacy_migration(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json"
            a=event("E1","02:00","02:01")
            old=event("OLD")
            old["event_time"]="2026-11-29T00:00:00+00:00"
            old["payload"]["order_timestamp"]=old["event_time"]
            p.write_text("\n".join(map(json.dumps,[a,old]))+"\n")
            first=process_stream(p,CONTRACT)
            self.assertEqual(first["rejected"][0]["reason"],"LATE_BEYOND_LOOKBACK")
            self.assertIn("OLD",first["seen_fingerprints"])
            with p.open("a") as f:
                f.write(json.dumps(old)+"\n")
                f.write(json.dumps(event("OLD","02:02","02:03"))+"\n")
            legacy={k:v for k,v in first.items() if k not in ("checkpoint_version","seen_fingerprints")}
            for prior in [first,legacy]:
                result=process_stream(p,CONTRACT,prior)
                self.assertEqual([r["event_id"] for r in result["accepted"]],["E1"])
                self.assertEqual([r["reason"] for r in result["rejected"]],
                                 ["LATE_BEYOND_LOOKBACK","DUPLICATE_EVENT_ID","CONFLICTING_EVENT_ID"])
                self.assertEqual(result["new_lines"],2)

    def test_16_repository_lock_process_and_recovery(self):
        import subprocess
        import sys
        from src.jyosthna_lock import repository_lock
        from src.publish_curated import recover_publish
        with tempfile.TemporaryDirectory() as t:
            root=Path(t)
            # A separate Python process holds the same lock. No live recovery,
            # direct publish, verify or run may proceed under it.
            code=("import sys; from src.jyosthna_lock import repository_lock; "
                  "ctx=repository_lock(sys.argv[1]); ctx.__enter__(); "
                  "print('LOCKED',flush=True); sys.stdin.readline()")
            child=subprocess.Popen([sys.executable,"-c",code,str(root)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
            try:
                self.assertEqual(child.stdout.readline().strip(),"LOCKED")
                with self.assertRaisesRegex(RuntimeError,"already running"): recover_publish(root)
                with self.assertRaisesRegex(RuntimeError,"already running"):
                    publish(root,"20261228T100000-aabbccdd",root,{},None,lambda:None)
                with self.assertRaisesRegex(RuntimeError,"already running"):
                    with repository_lock(root): pass
                from src.verify_jyosthna import verify
                from src.run_jyosthna import run
                with self.assertRaisesRegex(RuntimeError,"already running"): verify(root)
                with self.assertRaisesRegex(RuntimeError,"already running"): run(root)
            finally:
                child.kill();child.communicate(timeout=10)
            with repository_lock(root):
                recover_publish(root)  # OS releases locks after process termination.
                with repository_lock(root): pass

    def test_17_commit_marker_failure_and_post_commit_recovery(self):
        from src.publish_curated import recover_publish
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);generation=root/"generation";checkpoint=root/"checkpoints/jyosthna_stream_checkpoint.json"
            for k in DATASET_DIRS:
                (generation/k).mkdir(parents=True);(generation/k/"marker").write_text("first")
            report={"quality":[{"dataset":k,"accepted":1} for k in list(DATASET_DIRS)[:5]],"started":"start","ended":"end","status":"PASS"}
            first="20261228T100000-aabbccdd";second="20261228T100001-11112222"
            prior={"published_run":{"run_id":first}}
            publish(root,first,generation,report,None,lambda:atomic_json(checkpoint,prior))
            for k in DATASET_DIRS:(generation/k/"marker").write_text("second")
            with self.assertRaisesRegex(RuntimeError,"commit marker missing"):
                publish(root,second,generation,report,prior,lambda:None)
            self.assertEqual(json.loads(checkpoint.read_text()),prior)
            self.assertTrue(all((root/"data/curated"/v/"marker").read_text()=="first" for v in DATASET_DIRS.values()))
            new={"published_run":{"run_id":second}}
            def commit_then_fail():
                atomic_json(checkpoint,new)
                raise RuntimeError("post-commit exception")
            with self.assertRaisesRegex(RuntimeError,"post-commit exception"):
                publish(root,second,generation,report,prior,commit_then_fail)
            recover_publish(root,prior)
            self.assertEqual(json.loads(checkpoint.read_text()),new)
            self.assertTrue(all((root/"data/curated"/v/"marker").read_text()=="second" for v in DATASET_DIRS.values()))
            self.assertFalse((root/"checkpoints/jyosthna_publish_journal.json").exists())

    def test_20_git_checkout_preserves_bytes(self):
        import subprocess
        import shutil
        with tempfile.TemporaryDirectory() as t:
            root=Path(t)
            shutil.copy2(ROOT/".gitattributes",root/".gitattributes")
            inp=root/"data/input";inp.mkdir(parents=True)
            expected={"stream_events.json":b'{"event_id":"X"}\n',"orders_batch.csv":b"order_id,amount\r\n1,2\r\n"}
            for name,content in expected.items():(inp/name).write_bytes(content)
            def git(*args):
                return subprocess.run(["git","-c","core.autocrlf=true",*args],cwd=root,check=True,
                                      stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            git("init","-q");git("add",".gitattributes","data/input")
            for name in expected:(inp/name).unlink()
            git("checkout-index","--all","--force")
            for name,content in expected.items():
                self.assertEqual((inp/name).read_bytes(),content)

    def test_21_process_crash_recovers_committed_or_uncommitted_generation(self):
        import subprocess
        import sys
        from src.publish_curated import recover_publish
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);generation=root/"generation";cp=root/"checkpoints/jyosthna_stream_checkpoint.json"
            for k in DATASET_DIRS:
                (generation/k).mkdir(parents=True);(generation/k/"marker").write_text("first")
            report={"quality":[{"dataset":k,"accepted":1} for k in list(DATASET_DIRS)[:5]],"started":"start","ended":"end","status":"PASS"}
            first="20261228T100000-aabbccdd";second="20261228T100001-11112222";prior={"published_run":{"run_id":first}}
            publish(root,first,generation,report,None,lambda:atomic_json(cp,prior))
            for k in DATASET_DIRS:(generation/k/"marker").write_text("second")
            child_code="""
import json, os, sys
from pathlib import Path
from src.batch_ingestion import atomic_json
from src.publish_curated import publish
root=Path(sys.argv[1])
checkpoint=root/"checkpoints/jyosthna_stream_checkpoint.json"
prior=json.loads(checkpoint.read_text())
run_id=sys.argv[2]
report=json.loads(sys.argv[3])
def commit():
    if sys.argv[4]=="after":
        atomic_json(checkpoint,{"published_run":{"run_id":run_id}})
    os._exit(17)
publish(root,run_id,root/"generation",report,prior,commit)
"""
            for phase in ["before","after"]:
                child=subprocess.run([sys.executable,"-c",child_code,str(root),second,json.dumps(report),phase],timeout=20)
                self.assertEqual(child.returncode,17)
                self.assertTrue((root/"checkpoints/jyosthna_publish_journal.json").exists())
                recover_publish(root,prior)
                expected="first" if phase=="before" else "second"
                self.assertTrue(all((root/"data/curated"/v/"marker").read_text()==expected for v in DATASET_DIRS.values()))
                self.assertEqual(json.loads(cp.read_text())["published_run"]["run_id"],first if phase=="before" else second)
                self.assertFalse((root/"checkpoints/jyosthna_publish_journal.json").exists())

class ReviewSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.spark=spark_session()
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_18_sensitive_invalid_and_duplicate_customer_rejects(self):
        spec=CONTRACT["datasets"]["customers"]
        obj={"customer_id":"C1","city":"City","customer_segment":"Retail","email":"private@example.test"}
        invalid={**obj,"customer_id":"","email":"invalid@example.test"}
        a,r,c=validate(self.spark,[staged(obj,1),staged(obj,2),staged(invalid,3)],"customers",spec)
        try:
            self.assertEqual(a.count(),1)
            rejects=audit_rejects(r,"customers",spec)
            self.assertEqual(len(rejects),2)
            self.assertNotIn("@example.test",json.dumps(rejects))
            self.assertNotIn("email",a.columns)
        finally:
            for df in c:df.unpersist()
    def test_19_decimal_curated_and_payload_json(self):
        from decimal import Decimal
        from src.stream_ingestion import payload_rows
        from src.transformation import event_analytics
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"events.json"
            e=event("PAY");e["event_type"]="payment"
            e["payload"]={"order_id":"T1","payment_id":"P1","payment_timestamp":e["event_time"],
                          "payment_amount":"EXACT","payment_method":"UPI","payment_status":"SUCCESS"}
            p.write_text(json.dumps(e).replace('"EXACT"','100000000000000.01')+"\n")
            state=process_stream(p,CONTRACT)
            a,r,c=validate(self.spark,payload_rows(state,CONTRACT)["payments"],"payments",CONTRACT["datasets"]["payments"])
            try:
                self.assertEqual(a.first().payment_amount,Decimal("100000000000000.01"))
                self.assertEqual(r.count(),0)
                events,windows=event_analytics(self.spark,state)
                write_parquet(events,Path(t)/"curated","arrow")
                import pyarrow.dataset as ds
                table=ds.dataset(Path(t)/"curated",format="parquet",partitioning="hive").to_table()
                data=json.loads(table["payload_json"][0].as_py(),parse_float=Decimal)
                self.assertEqual(data,{**e["payload"],"payment_amount":Decimal("100000000000000.01")})
                self.assertEqual(windows.count(),5)
            finally:
                for df in c:df.unpersist()

if __name__=="__main__":unittest.main(verbosity=2)
