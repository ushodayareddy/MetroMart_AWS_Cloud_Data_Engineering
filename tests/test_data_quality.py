"""Actual controlled fixture tests (never alter shared input). Run at repository root."""
import csv
import hashlib
import json
import os
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from src.batch_ingestion import read_csv,load_contract,digest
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
            publish(root,first,generation,report,None,lambda:None)
            self.assertEqual((root/"data/curated/inventory/marker").read_text(),"first")
            self.assertTrue((root/"outputs/quality/quality_summary.csv").is_file())
            for k in DATASET_DIRS:(generation/k/"marker").write_text("second")
            with self.assertRaisesRegex(RuntimeError,"Controlled publication failure"):
                publish(root,second,generation,report,prior,lambda:None,fail_after=3)
            self.assertTrue(all((root/"data/curated"/v/"marker").read_text()=="first" for v in DATASET_DIRS.values()))
            self.assertFalse((root/"checkpoints/jyosthna_publish_journal.json").exists())
            publish(root,second,generation,report,prior,lambda:None)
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
                self.assertEqual(accepted.first().quantity,3)
                self.assertEqual(audit_rejects(rejected,"orders")[0]["reason"],"CONFLICTING_BUSINESS_KEY_SUPERSEDED")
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
        accepted,rejected,cached=validate(self.spark,[staged(order(),1)],"orders",ORDER)
        try:
            with tempfile.TemporaryDirectory() as t:
                path=Path(t)/"orders"
                write_parquet(accepted,path,"arrow")
                tbl=ds.dataset(path,format="parquet",partitioning="hive").to_table()
                self.assertEqual(tbl.num_rows,1)
                self.assertEqual(str(tbl["net_amount"][0].as_py()),"200.00")
                self.assertEqual(str(tbl["order_timestamp"][0].as_py()),"2026-12-01 00:00:00")
        finally:
            for frame in cached:frame.unpersist()

if __name__=="__main__":unittest.main(verbosity=2)
