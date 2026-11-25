"""Sinh Flink SQL từ form của analyst.

Đây là phần duy nhất của rule engine không có framework lo: mọi toán hạng
phải là identifier có trong entity schema hoặc literal đã ép kiểu, nên phần
này là bề mặt injection duy nhất của hệ thống.
"""

import re
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationInfo, model_validator

IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
WINDOW_SIZE = re.compile(r"^(?P<n>[1-9][0-9]{0,4})(?P<unit>[smh])$")

UNIT_SQL = {"s": "SECOND", "m": "MINUTE", "h": "HOUR"}
UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600}
MAX_WINDOW_SECONDS = 24 * 3600

NUMERIC_TYPES = {"number", "double", "float"}
INTEGER_TYPES = {"integer", "bigint", "int", "long"}
STRING_TYPES = {"string", "text", "varchar"}

Op = Literal["eq", "neq", "gt", "gte", "lt", "lte", "in", "not_in", "exists"]
OP_SQL = {
    "eq": "=",
    "neq": "!=",
    "gt": ">",
    "gte": ">=",
    "lt": "<",
    "lte": "<=",
}


class Condition(BaseModel):
    field: str
    op: Op
    value: Any = None


class Window(BaseModel):
    type: Literal["sliding", "tumbling"]
    size: str


class CountGate(BaseModel):
    gte: int = Field(ge=1)


class SumGate(BaseModel):
    field: str
    gte: float


class Aggregate(BaseModel):
    count: CountGate | None = None
    sum: SumGate | None = None


class RuleForm(BaseModel):
    rule_name: str
    entity: str
    mode: Literal["shadow", "enforce"]
    severity: str
    route: str
    window: Window
    all: list[Condition]
    aggregate: Aggregate

    @model_validator(mode="after")
    def _check_window_size(self) -> "RuleForm":
        seconds = window_seconds(self.window.size)
        if seconds > MAX_WINDOW_SECONDS:
            raise ValueError(f"window size tối đa 24h, nhận {self.window.size}")
        return self

    @model_validator(mode="after")
    def _check_against_entity_schema(self, info: ValidationInfo) -> "RuleForm":
        schema = (info.context or {}).get("schema") or {}
        props = schema.get("properties") or {}
        for cond in self.all:
            cond.value = coerce_condition(cond, props)
        if self.aggregate.sum is not None and not is_known_column(
            self.aggregate.sum.field, props
        ):
            raise ValueError(
                f"cột {self.aggregate.sum.field!r} không có trong entity schema"
            )
        return self


class RuleSql(BaseModel):
    view_sql: str
    hit_insert: str
    candidate_insert: str | None = None
    statements: list[str]


def window_seconds(size: str) -> int:
    m = WINDOW_SIZE.match(size)
    if not m:
        raise ValueError(f"window size không hợp lệ: {size!r} (dùng 30s/10m/24h)")
    return int(m["n"]) * UNIT_SECONDS[m["unit"]]


def window_interval(size: str) -> str:
    m = WINDOW_SIZE.match(size)
    if not m:
        raise ValueError(f"window size không hợp lệ: {size!r}")
    return f"INTERVAL '{int(m['n'])}' {UNIT_SQL[m['unit']]}"


def is_known_column(field: str, props: dict) -> bool:
    return bool(IDENT.match(field)) and field in props


def coerce_condition(cond: Condition, props: dict) -> Any:
    if not is_known_column(cond.field, props):
        raise ValueError(f"cột {cond.field!r} không có trong entity schema")
    column_type = (props[cond.field] or {}).get("type", "")
    if cond.op == "exists":
        return None
    if cond.op in ("in", "not_in"):
        if not isinstance(cond.value, list) or not cond.value:
            raise ValueError(f"{cond.op} cần danh sách khác rỗng")
        return [coerce_scalar(v, column_type) for v in cond.value]
    return coerce_scalar(cond.value, column_type)


def coerce_scalar(value: Any, column_type: str) -> Any:
    if column_type in NUMERIC_TYPES:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{value!r} không phải số (cột kiểu {column_type})")
        return value
    if column_type in INTEGER_TYPES:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{value!r} không phải số nguyên")
        return value
    if column_type in STRING_TYPES:
        if not isinstance(value, str):
            raise ValueError(f"{value!r} không phải chuỗi")
        return value
    if column_type == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{value!r} không phải boolean")
        return value
    raise ValueError(f"kiểu cột {column_type!r} chưa được hỗ trợ trong rule form")


def literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def condition_sql(cond: Condition) -> str:
    if cond.op == "exists":
        return f"{cond.field} IS NOT NULL"
    if cond.op == "in":
        return f"{cond.field} IN ({', '.join(literal(v) for v in cond.value)})"
    if cond.op == "not_in":
        return f"{cond.field} NOT IN ({', '.join(literal(v) for v in cond.value)})"
    return f"{cond.field} {OP_SQL[cond.op]} {literal(cond.value)}"


def validate_form(form: dict, entity_schema: dict) -> RuleForm:
    return RuleForm.model_validate(form, context={"schema": entity_schema})


def build_rule_sql(rule: RuleForm, rule_id: str, version: int) -> RuleSql:
    interval = window_interval(rule.window.size)
    if rule.window.type == "sliding":
        window_fn = f"HOP(TABLE events, DESCRIPTOR(ts_event), INTERVAL '1' MINUTE, {interval})"
    else:
        window_fn = f"TUMBLE(TABLE events, DESCRIPTOR(ts_event), {interval})"

    identity = literal(f"{rule_id}|{version}|{rule.entity}|{rule.window.type}|{rule.window.size}")
    hit_id_expr = (
        f"MD5(CONCAT({identity}, CAST(entity_id AS STRING), '|', "
        "CAST(window_start AS STRING)))"
    )

    select_cols = [
        f"{hit_id_expr} AS hit_id",
        "entity_id",
        "MAX(event_id) AS event_id",
        "window_start",
        "window_end",
        "COUNT(*) AS n",
    ]
    has_sum = rule.aggregate.sum is not None
    if has_sum:
        select_cols.append(f"SUM({rule.aggregate.sum.field}) AS total")

    where = " AND ".join(condition_sql(c) for c in rule.all) or "TRUE"

    having_parts: list[str] = []
    reasons: list[str] = []
    if rule.aggregate.count is not None:
        having_parts.append(f"COUNT(*) >= {rule.aggregate.count.gte}")
        reasons.append(f"count>={rule.aggregate.count.gte}")
    if rule.aggregate.sum is not None:
        having_parts.append(
            f"SUM({rule.aggregate.sum.field}) >= {literal(rule.aggregate.sum.gte)}"
        )
        reasons.append(f"sum>={literal(rule.aggregate.sum.gte)}")

    view_sql = (
        "CREATE TEMPORARY VIEW hits AS\n"
        "SELECT " + ",\n       ".join(select_cols) + "\n"
        f"FROM TABLE({window_fn})\n"
        f"WHERE {where}\n"
        "GROUP BY entity_id, window_start, window_end"
    )
    if having_parts:
        view_sql += "\nHAVING " + " AND ".join(having_parts)

    evidence = "CONCAT('n=', CAST(n AS STRING)"
    if has_sum:
        evidence += ", ';total=', CAST(total AS STRING)"
    evidence += ")"

    reasons_literal = literal(", ".join(reasons))
    hit_insert = (
        "INSERT INTO lake.gold.rule_hits\n"
        "SELECT hit_id,\n"
        f"       {literal(rule_id)},\n"
        f"       {version},\n"
        "       entity_id,\n"
        "       event_id,\n"
        f"       {literal(rule.severity)},\n"
        f"       {literal(rule.mode)},\n"
        f"       {literal(rule.route)},\n"
        f"       {reasons_literal},\n"
        f"       {evidence},\n"
        "       window_end\n"
        "FROM hits"
    )

    candidate_insert = None
    if rule.mode == "enforce":
        candidate_insert = (
            "INSERT INTO fluss.fraud.detect_candidates\n"
            "SELECT hit_id,\n"
            "       hit_id,\n"
            f"       {literal(rule_id)},\n"
            f"       {version},\n"
            f"       {literal(rule.rule_name)},\n"
            f"       {literal(rule.entity)},\n"
            "       entity_id,\n"
            "       event_id,\n"
            f"       {literal(rule.severity)},\n"
            f"       {literal(rule.route)},\n"
            f"       {reasons_literal},\n"
            f"       {evidence},\n"
            "       window_start,\n"
            "       window_end\n"
            "FROM hits"
        )

    statements = [view_sql, hit_insert]
    if candidate_insert is not None:
        statements.append(candidate_insert)

    return RuleSql(
        view_sql=view_sql,
        hit_insert=hit_insert,
        candidate_insert=candidate_insert,
        statements=statements,
    )
