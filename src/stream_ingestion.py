"""Append-only NDJSON checkpoints with exact numeric parsing and safe payloads."""
import hashlib
import json
from decimal import Decimal
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import sleep
from src.batch_ingestion import validate_stream_prefix, digest

CHECKPOINT_VERSION = 2
REDACTED = "[REDACTED: see restricted immutable raw snapshot and row number]"

def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be a timezone-aware string")
    parsed = datetime.fromisoformat(value.replace("Z","+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp has no timezone")
    return parsed.astimezone(timezone.utc)

def canonical(value):
    """Serialize Decimal as an exact JSON number, with bounded numeric size."""
    if isinstance(value, Decimal):
        if not value.is_finite() or abs(value.adjusted()) > 38 or abs(value.as_tuple().exponent) > 38:
            raise ValueError("Non-finite or out-of-range JSON number")
        return format(value, "f")
    if isinstance(value, dict):
        return "{" + ",".join(canonical(k)+":"+canonical(v) for k,v in sorted(value.items())) + "}"
    if isinstance(value, (list,tuple)):
        return "[" + ",".join(canonical(v) for v in value) + "]"
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",",":"))

def _parse_decimal(text):
    # Decimal avoids silently rounding e.g. 100000000000000.01.
    value = Decimal(text)
    if not value.is_finite() or abs(value.adjusted()) > 38 or abs(value.as_tuple().exponent) > 38:
        raise ValueError("Non-finite or out-of-range JSON number")
    return value

def _duplicate_keys(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("Duplicate JSON key")
        out[key] = value
    return out

def _reject_constant(_):
    raise ValueError("Non-finite JSON number")

def _process(lines, source, contract, prev, start, delay_seconds):
    accepted = list(prev.get("accepted",[]))
    rejected = list(prev.get("rejected",[]))
    seen = dict(prev.get("seen_fingerprints", {}))
    high = timestamp(prev["max_event_time"]) if prev.get("max_event_time") else None
    max_lag = timedelta(minutes=contract["watermark_minutes"])
    lookback = timedelta(hours=contract["lookback_hours"])
    types = contract["stream"]["types"]
    allowed_envelope = set(contract["stream"]["required"])
    for num, raw in enumerate(lines[start:],start+1):
        if delay_seconds:
            sleep(delay_seconds)
        event = None
        def reject(reason):
            event_id = event.get("event_id") if isinstance(event,dict) else None
            try:
                if isinstance(event_id,str):
                    event_id.encode("utf-8")
                else:
                    event_id=None
            except UnicodeError:
                event_id=None
            rejected.append({"dataset":"stream_events","source":source,"row_number":num,
                             "event_id":event_id,
                             "reason":reason,"raw":REDACTED})
        try:
            event = json.loads(raw, parse_float=_parse_decimal, parse_constant=_reject_constant,
                               object_pairs_hook=_duplicate_keys)
        except (ValueError,UnicodeError,ArithmeticError,RecursionError):
            reject("MALFORMED_JSON")
            continue
        if not isinstance(event,dict) or not allowed_envelope.issubset(event):
            reject("MISSING_EVENT_FIELDS")
            continue
        if set(event) - allowed_envelope:
            reject("UNDECLARED_EVENT_FIELDS")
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
        if set(obj) - (set(spec["fields"]) - set(spec.get("sensitive",[]))):
            reject("UNDECLARED_PAYLOAD_FIELDS")
            continue
        if any(v is not None and not isinstance(v,(str,int,Decimal)) or isinstance(v,bool)
               for v in obj.values()):
            reject("INVALID_PAYLOAD_VALUE")
            continue
        try:
            et, it = timestamp(event["event_time"]),timestamp(event["ingestion_time"])
            if it < et or timestamp(obj[spec["timestamp"]]) != et:
                raise ValueError("event/payload timestamp mismatch")
        except (ValueError,TypeError,KeyError,OverflowError):
            reject("INVALID_EVENT_TIMESTAMP")
            continue
        try:
            payload_json = canonical(obj)
            fingerprint = hashlib.sha256(canonical([kind,et.isoformat(),obj]).encode("utf-8")).hexdigest()
            # Ensure all stored UTF-8 text is serializable before reserving the ID.
            event_id.encode("utf-8")
        except (ValueError,TypeError,UnicodeError,ArithmeticError,RecursionError):
            reject("INVALID_EVENT_FINGERPRINT")
            continue
        if event_id in seen:
            reject("DUPLICATE_EVENT_ID" if fingerprint == seen[event_id] else "CONFLICTING_EVENT_ID")
            continue
        # A valid, identified event reserves its ID even if rejected by the
        # lookback. Persist this map across checkpoint/replay.
        seen[event_id] = fingerprint
        watermark = high-max_lag if high else None
        late = bool(watermark and et < watermark)
        if late and high-et > lookback:
            reject("LATE_BEYOND_LOOKBACK")
            continue
        high = max(high,et) if high else et
        # Checkpoint uses strings for Decimal tokens to avoid binary rounding.
        # payload_json separately retains their actual JSON numeric types.
        safe_payload = {k:format(v,"f") if isinstance(v,Decimal) else v for k,v in obj.items()}
        accepted.append({"event_id":event_id,"event_type":kind,"event_time":et.isoformat(),
                         "ingestion_time":it.isoformat(),"latency_seconds":int((it-et).total_seconds()),
                         "late":late,"partition_date":et.date().isoformat(),"payload":safe_payload,
                         "payload_json":payload_json,"fingerprint":fingerprint,"line_number":num})
    return {"checkpoint_version":CHECKPOINT_VERSION,"last_line":len(lines),
            "prefix_sha256":digest(b"".join(lines)),
            "max_event_time":high.isoformat() if high else None,
            "watermark":(high-max_lag).isoformat() if high else None,
            "accepted":accepted,"rejected":rejected,"seen_fingerprints":seen,
            "new_lines":len(lines)-start,
            "late_events":[{"event_id":r["event_id"],"partition_date":r["partition_date"],"latency_seconds":r["latency_seconds"]}
                           for r in accepted if r["late"]]}

def process_stream(path, contract, previous=None, delay_seconds=0):
    if delay_seconds < 0:
        raise ValueError("delay must be nonnegative")
    # Read the immutable snapshot once; validate and process identical bytes.
    lines, start = validate_stream_prefix(Path(path).read_bytes(), previous)
    prev = previous or {}
    source = Path(path).name
    if prev and prev.get("checkpoint_version") != CHECKPOINT_VERSION:
        # Rebuild old state from the authenticated committed prefix, not from
        # lossy old payload objects or unredacted rejects. No reset is needed.
        prev = _process(lines[:start], source, contract, {}, 0, 0)
    return _process(lines, source, contract, prev, start, delay_seconds)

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
            row[field] = str(val) if val is not None and isinstance(val,(str,int,Decimal)) and not isinstance(val,bool) else None
        row.update(_source="stream_events.json",_row_number=event["line_number"],_raw=event["payload_json"])
        result[dataset].append(row)
    return result
