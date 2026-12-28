"""Local immutable raw landing and CSV string-stage ingestion."""
import csv
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

def utc_now():
    return datetime.now(timezone.utc).isoformat()

def digest(data):
    return hashlib.sha256(data).hexdigest()

def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, indent=2, ensure_ascii=False, allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def load_contract(root):
    return json.loads((Path(root)/"config/data_contract.json").read_text(encoding="utf-8"))

def land_sources(root, contract, manifest_required=True):
    """Validate bytes against Usha's manifest; never regenerate or overwrite input."""
    root = Path(root).resolve()
    input_root = root/"data/input"
    names = [v["file"] for v in contract["datasets"].values()] + [contract["stream"]["file"]]
    manifest = json.loads((root/"config/input_manifest.json").read_text()) if manifest_required else {}
    # Reuse only checksum-verified objects from the local ingestion database.
    registered = {}
    dbpath = root/"checkpoints/ingestion_ledger.db"
    if dbpath.is_file() and manifest_required:
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(dbpath.as_uri()+"?mode=ro", uri=True)) as db:
            for fname, sha256, key in db.execute("SELECT file_name, checksum, object_key FROM ingestion_ledger"):
                path = (root/key).resolve()
                if not path.is_relative_to((root/"data/raw").resolve()):
                    raise ValueError("Invalid landing key")
                registered[fname, sha256] = path
    snapshots = {}
    ledger = []
    for name in names:
        source = input_root/name
        content = source.read_bytes()
        sha = digest(content)
        if manifest_required and manifest.get(name, {}).get("sha256") != sha:
            raise ValueError(f"Source checksum differs from input_manifest.json: {name}")
        date = utc_now()[:10]
        raw = root/"data/raw"/f"source={source.stem}"/f"ingest_date={date}"/sha/name
        # Check old arrivals across dates so a retry never writes a second copy.
        prior = sorted((root/"data/raw"/f"source={source.stem}").glob(f"ingest_date=*/{sha}/{name}"))
        if (name, sha) in registered:
            prior = [registered[name, sha]]
        if prior:
            raw = prior[0]
            if digest(raw.read_bytes()) != sha:
                raise ValueError(f"Raw snapshot damaged: {name}")
            disposition = "REUSED_IMMUTABLE_RAW"
        else:
            raw.parent.mkdir(parents=True, exist_ok=True)
            with raw.open("xb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            disposition = "NEW_RAW_LANDING"
        ledger.append({"source":name,"object_key":raw.relative_to(root).as_posix(),"sha256":sha,
                       "arrival_time":datetime.fromtimestamp(raw.stat().st_mtime,timezone.utc).isoformat(),"observed_at":utc_now(),"status":"LANDED","disposition":disposition,
                       "input_bytes":len(content)})
        snapshots[name] = raw
    return snapshots, ledger

def normalized_header(value):
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")

def read_csv(path, dataset, spec):
    """Return (rows, malformed/schema rejects, schema audit). Rows retain raw JSON."""
    expected = list(spec["fields"])
    optional = set(spec.get("optional", []))
    rows, rejected = [], []
    with Path(path).open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, strict=True)
        header = next(reader, [])
        normalized = [normalized_header(h) for h in header]
        mapped = [spec.get("aliases", {}).get(h,h) for h in normalized]
        missing = sorted(set(expected) - set(mapped) - optional)
        extra = sorted(set(mapped) - set(expected))
        duplicate = len(mapped) != len(set(mapped))
        alias_changes = {a:b for a,b in zip(normalized,mapped) if a != b}
        incompatible = bool(missing or extra or duplicate or not header)
        schema = {"dataset":dataset,"original_columns":header,"normalized_columns":mapped,
                  "missing":missing,"unexpected":extra,"duplicate_columns":duplicate,
                  "approved_aliases":alias_changes,
                  "schema_version":spec.get("alias_version","1.0") if alias_changes else "1.0",
                  "status":"QUARANTINED" if incompatible else ("COMPATIBLE_EVOLUTION" if alias_changes else "PASS")}
        if not header:
            rejected.append({"dataset":dataset,"source":Path(path).name,"row_number":0,
                             "reason":"EMPTY_OR_MISSING_HEADER","raw":""})
        for number, values in enumerate(reader, 2):
            raw = json.dumps({"header":header,"values":values},ensure_ascii=False)
            reason = "INCOMPATIBLE_SCHEMA" if incompatible else ("CSV_FIELD_COUNT_MISMATCH" if len(values)!=len(header) else None)
            if reason:
                rejected.append({"dataset":dataset,"source":Path(path).name,"row_number":number,"reason":reason,"raw":raw})
                continue
            row = dict(zip(mapped, values))
            out = {field:row.get(field) for field in expected}
            out.update(_source=Path(path).name,_row_number=number,_raw=raw)
            rows.append(out)
    return rows, rejected, schema
