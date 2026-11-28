"""E2E cho Job SINK (Task 7): `fluss.fraud.verdicts` -> ngưỡng cố định -> Postgres `shop.alerts`.

Cần stack chạy + job SINK đang RUNNING (pipeline.name = fraud-alerts). Không có SQL Gateway / Flink REST /
Postgres thì skip; SINK chưa chạy thì FAIL (đó là thứ đang test). Nộp job SINK:
    python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/30_alerts.sql

Cô lập: mọi verdict_id của test mang tiền tố `t7-<epoch>-`. Cuối module test xoá các dòng của mình trong
Postgres. Bảng log Fluss không xoá được dòng: verdict của test còn lại trong `fluss.fraud.verdicts` (và Iceberg
sau khi tiering) dưới tiền tố `t7-`; nếu SINK được nộp lại (đọc từ earliest) các dòng đó được upsert lại vào
`shop.alerts`, nên chặng sau cần lọc tiền tố `t7-`/`t6-`/`t6fix-`.

Chèn verdict giả vào Fluss cần một slot rảnh trong TaskManager (mỗi `INSERT INTO` là một job riêng).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
import urllib.error
import urllib.request
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts import generator  # noqa: E402
from scripts.run_sql import Gateway, build_env, split_statements  # noqa: E402

CATALOG_SQL = REPO_ROOT / "jobs" / "sql" / "00_catalog.sql"
SINK_PIPELINE_NAME = "fraud-alerts"
ALERTS_TABLE = "shop.alerts"
# Chờ tối đa cho SINK đưa dòng vào Postgres (JDBC flush 1s + checkpoint 10s + đọc log Fluss).
ALERT_DEADLINE_S = 90.0
POLL_INTERVAL_S = 1.0
INSERT_TIMEOUT_S = 90.0
# Tham số dưới ngưỡng/trên ngưỡng quanh ALERT_MIN_CONFIDENCE (không hardcode ngưỡng).
EPS = 0.01

def _verdict_values(verdict_id: str, decision: Optional[str], confidence: Optional[float], now_ms: int) -> str:
    dec = "CAST(NULL AS STRING)" if decision is None else "'%s'" % decision
    conf = "CAST(NULL AS DOUBLE)" if confidence is None else "CAST(%r AS DOUBLE)" % confidence
    return "('%s', '%s-acct', %s, %s, '[\"test\"]', 'test-model', TO_TIMESTAMP_LTZ(%d, 3))" % (
        verdict_id, verdict_id, dec, conf, now_ms,
    )

class Env:
    """Gateway session có catalog Fluss + truy cập Postgres."""

    def __init__(self) -> None:
        self.env = build_env()
        url = self.env.get("SQL_GATEWAY_URL", "http://localhost:18083")
        try:
            self.gw = Gateway(url)
            self.sid = self.gw.open_session()
        except (urllib.error.URLError, OSError) as exc:
            pytest.skip("SQL Gateway %s không truy cập được: %s" % (url, exc))
        self.user = self.env.get("POSTGRES_USER", "fraud")
        self.db = self.env.get("POSTGRES_DB", "fraud")
        try:
            self.psql("SELECT 1")
        except RuntimeError as exc:
            pytest.skip("Postgres (docker compose) không truy cập được: %s" % exc)
        self.run("SET 'table.local-time-zone' = 'UTC'")
        for stmt in split_statements(CATALOG_SQL.read_text(encoding="utf-8")):
            self.run(stmt)  # lỗi catalog ném RuntimeError: phải fail to

    def run(self, stmt: str, timeout_s: float = INSERT_TIMEOUT_S) -> List[List[object]]:
        oid = self.gw.execute(self.sid, stmt)
        return list(self.gw.rows(self.sid, oid, timeout_s))

    def psql(self, sql: str) -> List[List[str]]:
        cmd = generator._psql_command(self.user, self.db) + ["-At", "-F", "|", "-c", sql]
        res = subprocess.run(cmd, capture_output=True, text=True, cwd=str(REPO_ROOT), check=False,
                             env={**os.environ, "NINEROUTER_API_KEY": generator.COMPOSE_PLACEHOLDER_KEY})
        if res.returncode != 0:
            raise RuntimeError("psql thất bại: %s" % res.stderr.strip())
        return [line.split("|") for line in res.stdout.splitlines() if line]

    def insert_verdicts(self, rows: List[Tuple[str, Optional[str], Optional[float]]]) -> None:
        now_ms = int(time.time() * 1000)  # đồng hồ thật, không ép thời gian
        values = ", ".join(_verdict_values(v, d, c, now_ms) for v, d, c in rows)
        self.run("INSERT INTO fluss.fraud.verdicts VALUES %s" % values)

    def alerts(self, prefix: str) -> Dict[str, List[str]]:
        rows = self.psql(
            "SELECT alert_id, status, confidence, account_id, created_at IS NOT NULL FROM %s WHERE alert_id LIKE '%s%%'"
            % (ALERTS_TABLE, prefix)
        )
        return {r[0]: r[1:] for r in rows}

    def wait_alerts(self, prefix: str, ids: List[str], pred=None) -> Dict[str, List[str]]:
        deadline = time.monotonic() + ALERT_DEADLINE_S
        got: Dict[str, List[str]] = {}
        while time.monotonic() < deadline:
            got = self.alerts(prefix)
            if all(i in got and (pred is None or pred(i, got[i])) for i in ids):
                return got
            time.sleep(POLL_INTERVAL_S)
        pytest.fail("SINK không đưa %s vào %s trong %.0fs; có: %r" % (ids, ALERTS_TABLE, ALERT_DEADLINE_S, got))

def _require_sink_running(env: Dict[str, str]) -> None:
    rest = env.get("FLINK_REST_URL", "http://localhost:18081")
    try:
        with urllib.request.urlopen(rest + "/jobs/overview", timeout=10) as resp:
            jobs = json.loads(resp.read().decode("utf-8"))["jobs"]
    except (urllib.error.URLError, OSError) as exc:
        pytest.skip("Flink REST %s không truy cập được: %s" % (rest, exc))
    if not [j for j in jobs if j["state"] == "RUNNING" and j["name"] == SINK_PIPELINE_NAME]:
        pytest.fail("không có job SINK RUNNING (pipeline.name=%s); nộp 00_catalog.sql + 30_alerts.sql" % SINK_PIPELINE_NAME)
    with urllib.request.urlopen(rest + "/overview", timeout=10) as resp:
        free = json.loads(resp.read().decode("utf-8"))["slots-available"]
    if free < 1:
        pytest.fail(
            "TaskManager không còn slot rảnh: mỗi INSERT verdict giả của test là một job cần 1 slot "
            "(NoResourceAvailableException). Giải phóng một slot (vd. tạm huỷ job AGENT/tiering) rồi chạy lại."
        )

@pytest.fixture(scope="module")
def env():
    e = Env()
    _require_sink_running(e.env)
    prefix = "t7-%s-" % uuid.uuid4().hex[:12]
    e.prefix = prefix
    try:
        yield e
    finally:
        e.psql("DELETE FROM %s WHERE alert_id LIKE '%s%%'" % (ALERTS_TABLE, prefix))
        e.gw.close_session(e.sid)

def _threshold(env: Env) -> float:
    return float(env.env["ALERT_MIN_CONFIDENCE"])

# (id suffix, decision, confidence, status mong đợi). Confidence: float = giá trị tuyệt đối; ("thr", d) = ngưỡng + d;
# None = NULL.
CASES = [
    ("fraud-above", "fraud", ("thr", EPS), "alert"),
    ("fraud-equal", "fraud", ("thr", 0.0), "alert"),  # đúng bằng ngưỡng: >= nên là alert
    ("fraud-below", "fraud", ("thr", -EPS), "review"),
    ("error", "error", None, "review"),
    ("error-zero", "error", 0.0, "review"),  # AGENT ghi confidence=0 cho error (giá trị tuyệt đối)
    ("legit-high", "legit", ("thr", EPS), "dismiss"),
    ("legit-low", "legit", 0.1, "dismiss"),
    ("unknown-decision", "maybe", ("thr", EPS), "review"),  # decision lạ: không được im lặng dismiss
    ("fraud-null-conf", "fraud", None, "review"),
    ("legit-null-conf", "legit", None, "review"),  # NULL confidence: không dismiss
    ("null-decision", None, ("thr", EPS), "review"),
]

def _conf(thr: float, spec) -> Optional[float]:
    if spec is None or isinstance(spec, float):
        return spec
    return round(thr + spec[1], 6)

@pytest.fixture(scope="module")
def mapped(env: Env) -> Dict[str, List[str]]:
    thr = _threshold(env)
    rows = [("%s%s" % (env.prefix, s), d, _conf(thr, c)) for s, d, c, _ in CASES]
    env.insert_verdicts(rows)
    return env.wait_alerts(env.prefix, [r[0] for r in rows])

@pytest.mark.parametrize("suffix,decision,conf,expected", CASES, ids=[c[0] for c in CASES])
def test_status_mapping(env: Env, mapped, suffix: str, decision, conf, expected: str) -> None:
    row = mapped["%s%s" % (env.prefix, suffix)]
    assert row[0] == expected, "decision=%r conf=%r -> %r, mong đợi %r" % (decision, conf, row[0], expected)

def test_alert_row_carries_confidence_and_time(env: Env, mapped) -> None:
    status, confidence, account, has_created = mapped["%sfraud-above" % env.prefix]
    assert float(confidence) == pytest.approx(round(_threshold(env) + EPS, 6))
    assert account == "%sfraud-above-acct" % env.prefix
    assert has_created == "t"

def _settle(env: Env) -> None:
    """Đợi SINK xử lý hết một lượt ghi: chèn thêm một verdict mốc `fraud` và đợi nó hiện ra thì mọi dòng chèn trước
    đó (cùng bucket, đọc theo thứ tự log) đã được ghi."""
    marker = "%smarker-%s" % (env.prefix, uuid.uuid4().hex[:8])
    env.insert_verdicts([(marker, "fraud", 1.0)])
    env.wait_alerts(env.prefix, [marker])

def test_monotonic_status_and_one_row_per_id(env: Env) -> None:
    """Ruling: không bao giờ hạ bậc (trigger shop.alerts_keep_highest_status). Hạ bậc -> dòng cũ nguyên vẹn;
    nâng bậc -> áp dụng; cùng bậc đổi confidence -> áp dụng; luôn đúng một dòng cho mỗi verdict_id."""
    thr = _threshold(env)
    hi, lo = round(thr + EPS, 6), round(thr - EPS, 6)
    p = env.prefix
    down, up, same = p + "mono-down", p + "mono-up", p + "mono-same"
    env.insert_verdicts([(down, "fraud", hi), (up, "fraud", lo), (same, "fraud", hi)])
    env.wait_alerts(p, [down, up, same])
    # Phát lại (DETECT restart -> AGENT chấm lại): fraud->legit, review->alert, alert->alert với confidence khác.
    env.insert_verdicts([(down, "legit", 0.1), (up, "fraud", hi), (same, "fraud", 0.99)])
    got = env.wait_alerts(p, [up, same], lambda i, r: (i == up and r[0] == "alert") or (i == same and r[1] == "0.99"))
    _settle(env)
    got = env.alerts(p)
    assert got[down][:2] == ["alert", str(hi)], "hạ bậc phải giữ nguyên dòng cũ (status và confidence), thấy %r" % got[down]
    assert got[up][0] == "alert", "nâng bậc review -> alert phải áp dụng"
    assert got[same][:2] == ["alert", "0.99"], "cùng bậc đổi confidence phải áp dụng"
    count = env.psql("SELECT count(*) FROM %s WHERE alert_id IN ('%s','%s','%s')" % (ALERTS_TABLE, down, up, same))
    assert count == [["3"]], "mỗi verdict_id đúng một dòng, thấy %r" % count

def test_alerts_table_not_published_to_cdc(env: Env) -> None:
    """shop.alerts không được vào shop_publication (không chảy ngược vào ingest)."""
    rows = env.psql("SELECT tablename FROM pg_publication_tables WHERE pubname = 'shop_publication' ORDER BY 1")
    assert rows, "shop_publication phải có bảng (accounts, transactions)"
    assert ["alerts"] not in rows, "shop.alerts lọt vào shop_publication: %r" % rows
