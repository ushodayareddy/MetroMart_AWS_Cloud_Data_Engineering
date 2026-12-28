"""Run Mission B/C from the team repository root. Local AWS-equivalent simulation."""
import argparse
import json
import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone
from src.batch_ingestion import land_sources,read_csv,load_contract,atomic_json,utc_now,digest
from src.stream_ingestion import process_stream,payload_rows
from src.data_quality import validate,audit_rejects
from src.transformation import spark_session,event_analytics
from src.parquet_writer import write_parquet
from src.publish_curated import DATASET_DIRS,publish,recover_publish
from pyspark.sql import functions as F
from src.jyosthna_lock import repository_lock

def run(root,writer="auto",allow_modified=False):
    with repository_lock(root):
        return _run_locked(root,writer,allow_modified)

def _run_locked(root,writer,allow_modified):
    root=Path(root).resolve()
    start=utc_now()
    run_id=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")+"-"+uuid.uuid4().hex[:8]
    contract=load_contract(root)
    reportdir=root/"outputs/quality/jyosthna"/run_id
    quarantine=root/"data/quarantine/jyosthna"/run_id
    curated=root/"outputs/jyosthna_generations"/run_id
    checkpoint=root/"checkpoints/jyosthna_stream_checkpoint.json"
    # All checkpoint state is committed only after the curated generation and quality reports exist.
    prev=json.loads(checkpoint.read_text(encoding="utf-8")) if checkpoint.exists() else None
    recover_publish(root,prev)
    ledger=[]; spark=None; accepted_frames={}; cached=[]; outcomes=[]; schemas=[]
    try:
        snapshots,ledger=land_sources(root,contract,not allow_modified,prev)
        for e in ledger:print("BATCH/STREAM RAW LANDING",e["source"],e["disposition"],e["sha256"][:16],flush=True)
        state=process_stream(snapshots[contract["stream"]["file"]],contract,prev)
        print(f"STREAM | {state['last_line']} lines | {len(state['accepted'])} accepted envelopes | {len(state['rejected'])} quarantined | {state['new_lines']} new lines")
        print(f"CHECKPOINT CANDIDATE | line {state['last_line']} | watermark {state['watermark']} | late {len(state['late_events'])}")
        print("LATE EVENTS:",state["late_events"])
        stream_rows=payload_rows(state,contract)
        spark=spark_session()
        for dataset,spec in contract["datasets"].items():
            rows,pre_reject,schema=read_csv(snapshots[spec["file"]],dataset,spec)
            schemas.append(schema)
            print("SCHEMA",dataset,schema["status"],schema["approved_aliases"],flush=True)
            batch_count=len(rows)+sum(r["row_number"]>0 for r in pre_reject)
            rows+=stream_rows[dataset]
            accepted,reject,caches=validate(spark,rows,dataset,spec,accepted_frames.get("customers"))
            cached.extend(caches)
            accepted=accepted.persist()
            cached.append(accepted)
            clean_count=accepted.count()
            rejects=pre_reject+audit_rejects(reject,dataset,spec)
            unparsed_records=sum(r["row_number"]==0 for r in pre_reject)
            duplicate_count=sum("BUSINESS_KEY" in r["reason"] for r in rejects)
            rejected_count=len(rejects)-unparsed_records
            count=batch_count+len(stream_rows[dataset])
            if clean_count+rejected_count!=count:
                raise AssertionError(f"{dataset} reconciliation failed")
            atomic_json(quarantine/f"{dataset}.json",rejects)
            atomic_json(reportdir/f"{dataset}_schema.json",schema)
            stats={"dataset":dataset,"source_rows":count,"batch_rows":batch_count,"stream_payload_rows":len(stream_rows[dataset]),
                   "accepted":clean_count,"rejected":rejected_count,"duplicate_rows":duplicate_count,
                   "rejection_pct":round(100*rejected_count/count,4) if count else 0,"schema_status":schema["status"]}
            if spec.get("timestamp"):
                freshest=accepted.agg(F.max(spec["timestamp"]).cast("string")).first()[0]
                stats["max_event_time_utc"]=(freshest.replace(" ","T")+"Z") if freshest else None
            else:stats["max_event_time_utc"]=None
            outcomes.append(stats)
            print("QUALITY",stats,flush=True)
            mode=write_parquet(accepted,curated/dataset,writer)
            print("PARQUET",dataset,mode,flush=True)
            accepted_frames[dataset]=accepted
        atomic_json(quarantine/"stream_events.json",state["rejected"])
        frames=accepted_frames
        totals=frames["orders"].agg(F.sum("gross_amount").alias("gross"),F.sum("discount").alias("discount"),F.sum("net_amount").alias("net")).first()
        batch_counts={x["dataset"]:x["batch_rows"] for x in outcomes}
        stream_audit,windows=event_analytics(spark,state)
        write_parquet(stream_audit,curated/"stream_events",writer)
        write_parquet(windows,curated/"event_windows_5min",writer)
        report={"run_id":run_id,"started":start,"ended":utc_now(),"status":"PASS","execution_mode":"LOCAL_AWS_EQUIVALENT",
                "quality":outcomes,"schema":schemas,"stream":{"source_lines":state["last_line"],"accepted_envelopes":len(state["accepted"]),
                "quarantined_envelopes":len(state["rejected"]),"new_lines":state["new_lines"],"late_events":state["late_events"],"watermark":state["watermark"]},
                "gross_amount":str(totals.gross),"discount":str(totals.discount),"net_amount":str(totals.net),
                "curated_path":"data/curated","generation_path":curated.relative_to(root).as_posix(),"curated_datasets":DATASET_DIRS,"quarantine_path":quarantine.relative_to(root).as_posix(),
                "input_hashes":{e["source"]:e["sha256"] for e in ledger}}
        # Re-read the physical Parquet files using PyArrow, independent of Spark/Hadoop.
        import pyarrow.dataset as ds
        for result in outcomes:
            physical=ds.dataset(curated/result["dataset"],format="parquet",partitioning="hive")
            if physical.count_rows()!=result["accepted"]:raise AssertionError("Parquet row count mismatch")
            if result["dataset"]=="customers" and "email" in physical.schema.names:raise AssertionError("Sensitive field leak")
        if any(x["status"]=="QUARANTINED" for x in schemas):
            report["status"]="HELD_INCOMPATIBLE_SCHEMA"
            atomic_json(reportdir/"quality_summary.json",report)
            atomic_json(reportdir/"ingestion_ledger.json",ledger)
            raise ValueError("Incompatible schema: generation held; checkpoint not advanced")
        for e in ledger:e["status"]="TRANSFORMED"
        atomic_json(reportdir/"ingestion_ledger.json",ledger)
        atomic_json(reportdir/"quality_summary.json",report)
        # This single file is both durable checkpoint and published-generation pointer.
        state["published_run"] = report
        publish(root,run_id,curated,report,prev,lambda:atomic_json(checkpoint,state))
        try:
            atomic_json(root/"outputs/quality/jyosthna_latest.json",report)
        except OSError as exc:
            print("WARNING: latest report mirror unavailable; checkpoint published_run is authoritative:",exc)
        print(f"PASS | {run_id} | gross {totals.gross} | discounts {totals.discount} | net {totals.net}")
        print(f"CHECKPOINT COMMITTED | {checkpoint} | line {state['last_line']}")
        print("CANONICAL PARQUET | data/curated/{orders,payments,customers,inventory,deliveries}")
        print("QUALITY CSV | outputs/quality/quality_summary.csv")
        print("REPORTS",reportdir)
        return report
    except Exception as err:
        atomic_json(reportdir/"failure.json",{"run_id":run_id,"started":start,"ended":utc_now(),"status":"FAILED","error":str(err),"ledger":ledger})
        raise
    finally:
        for frame in cached:frame.unpersist()
        if spark:spark.stop()

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--root",default=".")
    p.add_argument("--writer",choices=["auto","spark","arrow"],default="auto")
    p.add_argument("--allow-modified-input",action="store_true",help="For isolated failure-test copies ONLY")
    a=p.parse_args()
    run(a.root,a.writer,a.allow_modified_input)
