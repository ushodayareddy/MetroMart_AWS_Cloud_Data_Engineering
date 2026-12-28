import pytest

from src.security_validation import CASES, LAKE, decide, load


@pytest.mark.parametrize("role,verb,path,expected", CASES)
def test_access(role, verb, path, expected):
    assert decide(load(role), "s3:" + verb, LAKE + "/data/" + path)[0] is expected


def test_explicit_deny_wins():
    grant = dict(Sid="Extra", Effect="Allow", Action=["s3:PutObject"], Resource="*")
    target = LAKE + "/data/raw/input"
    assert decide([grant], "s3:PutObject", target)[0]
    assert decide([grant] + load("analytics"), "s3:PutObject", target) == (False, "ProtectLake")


def test_separate_results_and_lists():
    rules = load("analytics")
    assert decide(rules, "s3:ListBucket", LAKE, "data/curated/approved/orders/")[0]
    assert not decide(rules, "s3:ListBucket", LAKE, "data/raw/")[0]
    assert not decide(rules, "s3:ListBucket", LAKE)[0]
    results = "arn:aws:s3:::metromart-results-example/"
    assert decide(rules, "s3:PutObject", results + "read/output.csv")[0]
    assert not decide(rules, "s3:PutObject", results + "other/output.csv")[0]
    assert not decide(rules, "glue:UpdateTable", "arn:aws:glue:ap-south-1:123456789012:table/metromart_safe/orders")[0]
