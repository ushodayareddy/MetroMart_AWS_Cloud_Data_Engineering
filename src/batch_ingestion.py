"""Local immutable raw landing and CSV string-stage ingestion."""
import csv
import hashlib
import io
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from src.jyosthna_lock import repository_lock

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

def complete_lines(content):
    """NDJSON records are committed only after their LF terminator arrives."""
    return [line for line in io.BytesIO(content) if line.endswith(b"\n")]

def validate_stream_prefix(content, previous):
    lines = complete_lines(content)
    start = (previous or {}).get("last_line", 0)
    if type(start) is not int or not 0 <= start <= len(lines):
        raise ValueError("Invalid checkpoint offset")
    if start and digest(b"".join(lines[:start])) != previous.get("prefix_sha256"):
        raise ValueError("Stream prefix changed; use a separate test workspace or approved reset")
    return lines, start

def _atomic_raw(path, content):
    """Finalize an immutable snapshot only after the complete write succeeds.
    Caller holds the repository lock. Temporary names never match arrival scans.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        # Hard-link publication is atomic and refuses to overwrite an existing file.
        # Both names are in the same local filesystem (NTFS or POSIX).
        os.link(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def land_sources(root, contract, manifest_required=True, previous=None):
    with repository_lock(root):
        return _land_sources(root, contract, manifest_required, previous)

def _land_sources(root, contract, manifest_required, previous):
    """Validate bytes against Usha's manifest; never regenerate or overwrite input."""
    root = Path(root).resolve()
    input_root = root/"data/input"
    names = [v["file"] for v in contract["datasets"].values()] + [contract["stream"]["file"]]
    manifest = json.loads((root/"config/input_manifest.json").read_text()) if manifest_required else {}
    snapshots = {}
    ledger = []
    for name in names:
        source = input_root/name
        content = source.read_bytes()
        sha = digest(content)
        is_stream = name == contract["stream"]["file"]
        if is_stream:
            lines, _ = validate_stream_prefix(content, previous)
        if manifest_required:
            meta = manifest.get(name, {})
            expected_sha = meta.get("sha256")
            # Immutable batch inputs require the full-file hash. The original
            # complete stream prefix must match the manifest, even after appends.
            if is_stream:
                count = meta.get("rows")
                valid = (type(count) is int and 0 <= count <= len(lines)
                         and digest(b"".join(lines[:count])) == expected_sha)
            else:
                valid = sha == expected_sha
            if not valid:
                raise ValueError(f"Source checksum differs from input_manifest.json: {name}")
        date = utc_now()[:10]
        raw = root/"data/raw"/f"source={source.stem}"/f"ingest_date={date}"/sha/name
        # Check old arrivals across dates so a retry never writes a second copy.
        prior = sorted((root/"data/raw"/f"source={source.stem}").glob(f"ingest_date=*/{sha}/{name}"))
        if prior:
            raw = prior[0]
            if digest(raw.read_bytes()) != sha:
                raise ValueError(f"Raw snapshot damaged: {name}")
            disposition = "REUSED_IMMUTABLE_RAW"
        else:
            _atomic_raw(raw, content)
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
        # Collect the physical lines consumed by each logical CSV record.
        # The parser resumes at its next record after a recoverable error.
        consumed = []
        def tracked():
            for line in handle:
                consumed.append(line)
                yield line
        reader = csv.reader(tracked(), strict=True)
        sensitive = bool(spec.get("sensitive"))
        def safe_raw(value):
            return "[REDACTED: sensitive dataset; see restricted immutable raw]" if sensitive else value
        malformed_header = False
        try:
            header = next(reader, [])
        except csv.Error:
            malformed_header = True
            header = []
        consumed.clear()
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
                             "reason":"MALFORMED_CSV_HEADER" if malformed_header else "EMPTY_OR_MISSING_HEADER","raw":safe_raw("")})
        while True:
            number = reader.line_num + 1
            consumed.clear()
            try:
                values = next(reader)
            except StopIteration:
                break
            except csv.Error:
                rejected.append({"dataset":dataset,"source":Path(path).name,"row_number":number,
                                 "reason":"MALFORMED_CSV_RECORD","raw":safe_raw("".join(consumed))})
                continue
            raw = safe_raw(json.dumps({"header":header,"values":values},ensure_ascii=False))
            reason = "INCOMPATIBLE_SCHEMA" if incompatible else ("CSV_FIELD_COUNT_MISMATCH" if len(values)!=len(header) else None)
            if reason:
                rejected.append({"dataset":dataset,"source":Path(path).name,"row_number":number,"reason":reason,"raw":raw})
                continue
            row = dict(zip(mapped, values))
            out = {field:row.get(field) for field in expected}
            out.update(_source=Path(path).name,_row_number=number,_raw=raw)
            rows.append(out)
    return rows, rejected, schema
