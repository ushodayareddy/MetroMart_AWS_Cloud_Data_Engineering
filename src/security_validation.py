"""Offline evaluator for the exact identity policy subset used here."""
import csv
import json
from datetime import datetime, timezone
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAKE = "arn:aws:s3:::metromart-day07-example"
CASES = [
    ("analytics", "PutObject", "raw/source=orders/probe.csv", False),
    ("ingestion", "PutObject", "raw/source=orders/input.csv", True),
    ("ingestion", "PutObject", "curated/orders/x", False),
    ("ingestion", "GetObject", "raw/x", False),
    ("transformation", "GetObject", "raw/x", True),
    ("transformation", "PutObject", "curated/orders/x", True),
    ("transformation", "PutObject", "quarantine/x", True),
    ("analytics", "GetObject", "curated/approved/orders/x", True),
    ("analytics", "DeleteObject", "curated/approved/orders/x", False),
    ("analytics", "GetObject", "curated/customers/x", False),
    ("analytics", "GetObject", "raw/x", False),
    ("analytics", "GetObject", "quarantine/x", False),
    ("analytics", "GetObject", "curated/approved/customers/x", True),
]


def load(role):
    if role not in {"analytics", "ingestion", "transformation"}:
        raise ValueError("Unknown role")
    doc = json.loads((ROOT / f"security/{role}_policy.json").read_text())
    if doc["Version"] != "2012-10-17" or not doc["Statement"]:
        raise ValueError("Unexpected policy")
    return doc["Statement"]


def matches(value, patterns):
    if isinstance(patterns, str):
        patterns = [patterns]
    return any(fnmatchcase(value, p) for p in patterns)


def decide(statements, action, resource, prefix=None):
    grant = None
    for rule in statements:
        if (rule.keys() - {"Sid", "Action", "Resource", "Effect", "Condition"}
                or rule["Effect"] not in ("Allow", "Deny")):
            raise ValueError("Unsupported statement")
        if not matches(action.lower(), [a.lower() for a in rule["Action"]]):
            continue
        if not matches(resource, rule["Resource"]):
            continue
        if "Condition" in rule:
            cond = rule["Condition"]
            if list(cond) != ["StringLike"] or list(cond["StringLike"]) != ["s3:prefix"]:
                raise ValueError("Unsupported condition")
            if prefix is None or not matches(prefix, cond["StringLike"]["s3:prefix"]):
                continue
        if rule["Effect"] == "Deny":
            return False, rule["Sid"]
        grant = rule["Sid"]
    return bool(grant), grant or "ImplicitDeny"


def evidence():
    for n, (role, verb, path, expected) in enumerate(CASES, 1):
        action, resource = "s3:" + verb, LAKE + "/data/" + path
        allowed, reason = decide(load(role), action, resource)
        yield dict(case=f"E{n:02}", utc=datetime.now(timezone.utc).isoformat(),
                   role=role, action=action, resource=resource,
                   expected="ALLOW" if expected else "ACCESS DENIED",
                   actual="ALLOW" if allowed else "ACCESS DENIED", control=reason,
                   result="PASS" if allowed == expected else "FAIL")


if __name__ == "__main__":
    rows = list(evidence())
    out = ROOT / "Evidence/Shreya/permissions.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for row in rows:
        print("Local IAM simulation |", *row.values())
    if any(r["result"] != "PASS" for r in rows):
        raise SystemExit(1)
