"""Publish the team-agreed canonical folders, retaining journaled rollback.

One writer only; consumers must wait until the publish journal is gone.
The checkpoint is the commit marker. Keep staged generations outside curated/.
"""
import csv
import json
import re
import shutil
from pathlib import Path
from src.batch_ingestion import atomic_json
from src.jyosthna_lock import repository_lock

DATASET_DIRS={"customers":"customers","orders":"orders","payments":"payments",
              "inventory_events":"inventory","delivery_events":"deliveries",
              "stream_events":"stream_events","event_windows_5min":"event_windows_5min"}
TARGETS=[f"data/curated/{v}" for v in DATASET_DIRS.values()]+["outputs/quality/quality_summary.csv"]

def _paths(root,run_id):
    if not re.fullmatch(r"[0-9]{8}T[0-9]{6}-[a-f0-9]{8}",run_id):
        raise ValueError("Invalid publish journal run ID")
    root=Path(root)
    return root/"data/.jyosthna_publish"/run_id,root/"checkpoints/jyosthna_publish_journal.json"

def _remove(path):
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    elif path.exists() or path.is_symlink():
        path.unlink()

def _read_checkpoint(root):
    path = Path(root)/"checkpoints/jyosthna_stream_checkpoint.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

def recover_publish(root,checkpoint=None):
    """Restore previous canonical folders if a publish did not commit.
    Read the committed marker only after obtaining the lock, not from a stale caller.
    """
    with repository_lock(root):
        return _recover_locked(root,_read_checkpoint(root))

def _recover_locked(root,checkpoint):
    root=Path(root)
    journal=root/"checkpoints/jyosthna_publish_journal.json"
    if not journal.exists():
        return
    info=json.loads(journal.read_text(encoding="utf-8"))
    work,_=_paths(root,info["run_id"])
    old_exists=info["old_exists"]
    if set(old_exists)!=set(TARGETS):
        raise ValueError("Invalid publication journal targets")
    committed=checkpoint and checkpoint.get("published_run",{}).get("run_id")==info["run_id"]
    if not committed:
        for target in TARGETS:
            dest=root/target
            backup=work/"backup"/target
            staged=work/"new"/target
            if backup.exists():
                if dest.exists():_remove(dest)
                backup.rename(dest)
            elif not old_exists[target] and not staged.exists() and dest.exists():
                # Target did not exist before this run and its staged candidate moved in.
                _remove(dest)
        print("RECOVERY | uncommitted canonical publication rolled back",flush=True)
    # Once rollback or commit is complete, the journal can be removed.
    journal.unlink()
    if work.exists():shutil.rmtree(work)

def publish(root,run_id,generation,report,prior_checkpoint,commit_checkpoint,fail_after=None):
    with repository_lock(root):
        return _publish_locked(root,run_id,generation,report,prior_checkpoint,commit_checkpoint,fail_after)

def _publish_locked(root,run_id,generation,report,prior_checkpoint,commit_checkpoint,fail_after):
    root=Path(root).resolve()
    if _read_checkpoint(root) != prior_checkpoint:
        raise RuntimeError("Checkpoint changed since generation started; rerun before publishing")
    work,journal=_paths(root,run_id)
    if journal.exists():
        raise RuntimeError("Publication already in progress; run recovery first")
    # Never replace another team's existing outputs in a fresh clone.
    for target in TARGETS:
        p=root/target
        if p.is_symlink():
            raise ValueError(f"Refusing symlink publication target {target}")
        if p.exists() and not prior_checkpoint:
            is_empty_dir=p.is_dir() and all(x.name==".gitkeep" for x in p.iterdir())
            if not is_empty_dir:raise FileExistsError(f"Existing output is not owned by this checkpoint: {target}")
    for internal,canonical in DATASET_DIRS.items():
        dest=work/"new/data/curated"/canonical
        dest.parent.mkdir(parents=True,exist_ok=True)
        shutil.copytree(generation/internal,dest)
    q=work/"new/outputs/quality/quality_summary.csv"
    q.parent.mkdir(parents=True,exist_ok=True)
    fields=["run_id","dataset","source_rows","batch_rows","stream_payload_rows","accepted","rejected","duplicate_rows","rejection_pct","schema_status","max_event_time_utc","started_at","ended_at","status"]
    with q.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fields,extrasaction="ignore")
        writer.writeheader()
        for item in report["quality"]:
            writer.writerow({**item,"dataset":DATASET_DIRS[item["dataset"]],"run_id":run_id,
                             "started_at":report["started"],"ended_at":report["ended"],"status":report["status"]})
    old_exists={path:(root/path).exists() for path in TARGETS}
    atomic_json(journal,{"run_id":run_id,"old_exists":old_exists})
    try:
        for i,target in enumerate(TARGETS,1):
            dest=root/target
            dest.parent.mkdir(parents=True,exist_ok=True)
            if old_exists[target]:
                backup=work/"backup"/target
                backup.parent.mkdir(parents=True,exist_ok=True)
                dest.rename(backup)
            (work/"new"/target).rename(dest)
            if fail_after==i:
                raise RuntimeError("Controlled publication failure")
        commit_checkpoint()
        committed = _read_checkpoint(root)
        if not committed or committed.get("published_run",{}).get("run_id") != run_id:
            raise RuntimeError("Checkpoint commit marker missing after publication")
    except BaseException:
        # Journal remains if restoration itself fails; next run restores it.
        # A callback may have completed its atomic replacement just before
        # an exception. Use the durable marker to distinguish commit/rollback.
        recover_publish(root)
        raise
    recover_publish(root)
