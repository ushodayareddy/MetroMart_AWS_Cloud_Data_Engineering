"""Durable line checkpoint; same feed or append only, deterministic event IDs."""
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from src.stream_simulator import replay

def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be a timezone-aware string")
    parsed = datetime.fromisoformat(value.replace("Z","+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp has no timezone")
    return parsed.astimezone(timezone.utc)

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",",":"), ensure_ascii=False, allow_nan=False)

def process_stream(path, contract, previous=None, delay_seconds=0):
    payload = Path(path).read_bytes()
    lines = payload.splitlines(keepends=True)
    prev = previous or {}
    start = prev.get("last_line",0)
    if type(start) is not int or start < 0 or start > len(lines):
        raise ValueError("Invalid checkpoint offset")
    if start and (hashlib.sha256(b"".join(lines[:start])).hexdigest()!=prev["prefix_sha256"]):
        raise ValueError("Stream prefix changed; use a separate test workspace or approved reset")
    accepted = list(prev.get("accepted",[]))
    rejected = list(prev.get("rejected",[]))
    seen = {row["event_id"]: row["fingerprint"] for row in accepted}
    high = timestamp(prev["max_event_time"]) if prev.get("max_event_time") else None
    max_lag = timedelta(minutes=contract["watermark_minutes"])
    lookback = timedelta(hours=contract["lookback_hours"])
    types = contract["stream"]["types"]
    for num, raw in replay(path,delay_seconds,start):
        text = raw.decode("utf-8",errors="replace").rstrip("\r\n")
        event = None
        def reject(reason):
            rejected.append({"dataset":"stream_events","source":Path(path).name,"row_number":num,
                             "event_id":event.get("event_id") if isinstance(event,dict) else None,"reason":reason,"raw":text})
        try:
            event = json.loads(raw, parse_constant=lambda _: (_ for _ in ()).throw(ValueError("non-finite JSON")))
        except (ValueError,UnicodeError):
            reject("MALFORMED_JSON")
            continue
        if not isinstance(event,dict) or any(k not in event for k in contract["stream"]["required"]):
            reject("MISSING_EVENT_FIELDS")
            continue
        event_id = event["event_id"]
        if not isinstance(event_id,str) or not event_id.strip():
            reject("MISSING_EVENT_ID")
            continue
        kind = event["event_type"]
        if not isinstance(kind,str) or kind not in types:
            reject("UNKNOWN_EVENT_TYPE")
            continue
        obj = event["payload"]
        spec = contract["datasets"][types[kind]]
        if not isinstance(obj,dict) or any(not isinstance(obj.get(k),str) or not obj[k].strip() for k in [spec["key"],"order_id"]):
            reject("MISSING_PAYLOAD_ID")
            continue
        try:
            et, it = timestamp(event["event_time"]),timestamp(event["ingestion_time"])
            if it < et or timestamp(obj[spec["timestamp"]]) != et:
                raise ValueError("event/payload timestamp mismatch")
        except (ValueError,TypeError,KeyError,OverflowError):
            reject("INVALID_EVENT_TIMESTAMP")
            continue
        fingerprint = hashlib.sha256(canonical([kind,et.isoformat(),obj]).encode()).hexdigest()
        if event_id in seen:
            reject("DUPLICATE_EVENT_ID" if fingerprint == seen[event_id] else "CONFLICTING_EVENT_ID")
            continue
        watermark = high-max_lag if high else None
        late = bool(watermark and et < watermark)
        if late and high-et > lookback:
            reject("LATE_BEYOND_LOOKBACK")
            continue
        high = max(high,et) if high else et
        accepted.append({"event_id":event_id,"event_type":kind,"event_time":et.isoformat(),
                         "ingestion_time":it.isoformat(),"latency_seconds":int((it-et).total_seconds()),
                         "late":late,"partition_date":et.date().isoformat(),"payload":obj,
                         "fingerprint":fingerprint,"line_number":num})
        seen[event_id] = fingerprint
    return {"last_line":len(lines),"prefix_sha256":hashlib.sha256(payload).hexdigest(),
            "max_event_time":high.isoformat() if high else None,
            "watermark":(high-max_lag).isoformat() if high else None,
            "accepted":accepted,"rejected":rejected,"new_lines":len(lines)-start,
            "late_events":[{"event_id":r["event_id"],"partition_date":r["partition_date"],"latency_seconds":r["latency_seconds"]}
                           for r in accepted if r["late"]]}

def payload_rows(state, contract):
    """Pass accepted envelope payloads to the same Spark quality gates as CSV."""
    result = {name:[] for name in contract["datasets"]}
    for event in state["accepted"]:
        dataset = contract["stream"]["types"][event["event_type"]]
        obj = event["payload"]
        spec = contract["datasets"][dataset]
        row = {}
        for field in spec["fields"]:
            val = obj.get(field)
            row[field] = str(val) if val is not None and isinstance(val,(str,int,float)) and not isinstance(val,bool) else None
        row.update(_source="stream_events.json",_row_number=event["line_number"],_raw=canonical(obj))
        result[dataset].append(row)
    return result
