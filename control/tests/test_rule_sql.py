import copy
from pathlib import Path

import pytest
from pydantic import ValidationError

from fraud_control.rule_sql import build_rule_sql, validate_form

FORM = {
    "rule_name": "3 lần/phút",
    "entity": "driver",
    "mode": "shadow",
    "severity": "high",
    "route": "agent",
    "window": {"type": "sliding", "size": "10m"},
    "all": [
        {"field": "event_type", "op": "eq", "value": "payment"},
        {"field": "amount", "op": "gt", "value": 20000000},
    ],
    "aggregate": {"count": {"gte": 3}, "sum": {"field": "amount", "gte": 50000000}},
}

SCHEMA = {
    "properties": {
        "entity_id": {"type": "string"},
        "event_id": {"type": "string"},
        "event_type": {"type": "string"},
        "amount": {"type": "number"},
        "driver_id": {"type": "string"},
    }
}


def valid_form(**overrides):
    form = copy.deepcopy(FORM)
    if "mode" in overrides:
        form["mode"] = overrides["mode"]
    if "window" in overrides:
        form["window"]["type"] = overrides["window"]
    if "size" in overrides:
        form["window"]["size"] = overrides["size"]
    if "count_gte" in overrides:
        form["aggregate"]["count"] = {"gte": overrides["count_gte"]}
    if "sum_gte" in overrides:
        form["aggregate"]["sum"] = {"field": "amount", "gte": overrides["sum_gte"]}
    if "eq_value" in overrides:
        form["all"][0]["value"] = overrides["eq_value"]
    return validate_form(form, SCHEMA)


def test_shadow_rule_has_no_candidate_insert():
    sql = build_rule_sql(valid_form(mode="shadow"), "r1", 3)
    assert sql.candidate_insert is None and len(sql.statements) == 2


def test_enforce_rule_inserts_into_candidates():
    sql = build_rule_sql(valid_form(mode="enforce"), "r1", 3)
    assert "detect_candidates" in sql.candidate_insert and len(sql.statements) == 3


def test_sliding_window_uses_hop_with_one_minute_slide():
    sql = build_rule_sql(valid_form(window="sliding", size="10m"), "r1", 1)
    assert "HOP(TABLE events" in sql.view_sql and "INTERVAL '1' MINUTE" in sql.view_sql


def test_tumbling_window_uses_tumble():
    sql = build_rule_sql(valid_form(window="tumbling", size="24h"), "r1", 1)
    assert "TUMBLE(TABLE events" in sql.view_sql and "INTERVAL '24' HOUR" in sql.view_sql


def test_aggregate_condition_lands_in_having():
    sql = build_rule_sql(valid_form(count_gte=3, sum_gte=50_000_000), "r1", 1)
    assert "HAVING COUNT(*) >= 3" in sql.view_sql and "SUM(amount) >= 50000000" in sql.view_sql


def test_window_longer_than_24h_is_rejected():
    with pytest.raises(ValidationError):
        valid_form(size="25h")


@pytest.mark.parametrize(
    "evil",
    [
        "amount; DROP TABLE x",
        "amount) OR (1=1",
        "amount' --",
        "1e9; SELECT * FROM secrets",
    ],
)
def test_identifier_not_in_entity_schema_is_rejected(evil):
    with pytest.raises(ValidationError):
        validate_form({**FORM, "all": [{"field": evil, "op": "gt", "value": 1}]}, SCHEMA)


def test_string_literal_is_escaped_not_interpolated():
    sql = build_rule_sql(valid_form(eq_value="pay'ment"), "r1", 1)
    assert "pay''ment" in sql.view_sql
    assert "pay'ment" not in sql.view_sql


def test_numeric_value_must_be_number():
    with pytest.raises(ValidationError):
        validate_form(
            {**FORM, "all": [{"field": "amount", "op": "gt", "value": "1 OR 1=1"}]}, SCHEMA
        )


def test_unknown_operator_is_rejected():
    with pytest.raises(ValidationError):
        validate_form(
            {**FORM, "all": [{"field": "amount", "op": "between", "value": 1}]}, SCHEMA
        )


def test_emit_fixtures():
    """Ghi SQL mẫu ra jobs/sql/fixtures để test JUnit của Task 6 đọc."""
    out = Path(__file__).resolve().parents[2] / "jobs" / "sql" / "fixtures"
    out.mkdir(parents=True, exist_ok=True)
    for name, mode in (("rule_shadow", "shadow"), ("rule_enforce", "enforce")):
        sql = build_rule_sql(valid_form(mode=mode), "r-1024", 3)
        (out / f"{name}.sql").write_text("\n\n".join(sql.statements) + "\n")

    shadow = (out / "rule_shadow.sql").read_text()
    enforce = (out / "rule_enforce.sql").read_text()
    assert "detect_candidates" not in shadow
    assert "detect_candidates" in enforce
