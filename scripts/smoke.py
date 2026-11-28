#!/usr/bin/env python3
"""Smoke test đầu-cuối của flow v2: Postgres -> CDC -> Fluss -> DETECT -> AGENT (LLM) -> SINK -> shop.alerts, và Fluss -> Iceberg -> Trino.

Chạy từ repo root (qua `make smoke` / `scripts/smoke.sh`, wrapper có kiểm tiền điều kiện):

    python3 -m scripts.smoke [--phase all|alerts|lake] [--run-id ID]

Các bước (tên ổn định, in ở dòng `FAIL <bước>`):
  seed          ghi account + giao dịch có nhãn của lần chạy này vào Postgres (dùng scripts/generator.py)
  fraud-alerts  đợi shop.alerts có dòng cho MỌI account gian lận của lần chạy
  lake-parity   đợi Trino `lake.fraud.transactions` có đúng số dòng của lần chạy bằng Postgres
  normal-quiet  không account bình thường nào có dòng trong shop.alerts

Mọi id của lần chạy mang tiền tố `smoke-<run-id>-`; truy vấn và dọn dẹp chỉ chạm tiền tố đó. Bảng log Fluss
không xoá được dòng nên giao dịch của smoke còn lại trong Fluss/Iceberg dưới tiền tố `smoke-`.

`fraud-alerts` chỉ đòi có MỘT dòng cho mỗi account gian lận (bất kể status): status do LLM + ngưỡng ALERT_MIN_CONFIDENCE
quyết, không tất định nên không phải thứ smoke khẳng định. Status và confidence được in ra; dòng `review` với
confidence 0 là verdict `error` (LLM chưa có kết luận) và được cảnh báo.

`--phase alerts` rồi `--phase lake --run-id <id>` tách hai nửa cho máy thiếu RAM (xem docs/ops/runbook.md);
dọn dẹp chạy sau nửa cuối hoặc khi có lỗi.

Cấu hình (shell > deploy/.env > jobs/sql/params.env), mọi giá trị có mặc định có tên bên dưới:
  SMOKE_ALERT_TIMEOUT_S, SMOKE_LAKE_TIMEOUT_S, SMOKE_POLL_INTERVAL_S, SMOKE_FRAUD_ACCOUNTS, SMOKE_NORMAL_ACCOUNTS,
  TRINO_URL, POSTGRES_USER, POSTGRES_DB, BURST_MIN_COUNT.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Sequence, TypeVar

from scripts import generator
from scripts.generator import Account, Transaction
from scripts.run_sql import build_env

STEP_SEED = "seed"
STEP_ALERTS = "fraud-alerts"
STEP_LAKE = "lake-parity"
STEP_QUIET = "normal-quiet"

PHASES = ("all", "alerts", "lake")
RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9]{4,32}$")  # đi thẳng vào LIKE của SQL nên chặn ký tự lạ
ID_PREFIX = "smoke"

# Thời gian chờ mặc định (giây). Alerts: độ trễ LLM đo được 40-73s mỗi candidate (docs/spikes/2026-11-27-flink-agents-run.md),
# gấp đôi mốc xấu nhất cho dao động của route 9router (146s) + ~60s cho CDC, watermark DETECT (10s cố ý chờ), checkpoint
# SINK (10s) và flush JDBC -> làm tròn 300. Lake: tiering đo 17-50s với vòng 60s (docs/spikes/2026-11-27-tiering-iceberg.md),
# cho 3 vòng -> 180.
DEFAULT_ALERT_TIMEOUT_S = 300.0
DEFAULT_LAKE_TIMEOUT_S = 180.0
DEFAULT_POLL_INTERVAL_S = 3.0
DEFAULT_FRAUD_ACCOUNTS = 2
DEFAULT_NORMAL_ACCOUNTS = 3
DEFAULT_TRINO_URL = "http://localhost:18080"  # TRINO_PORT trong deploy/.env
TRINO_USER = "smoke"
TRINO_HTTP_TIMEOUT_S = 60.0
TRINO_POLL_PAUSE_S = 0.3
LAKE_TABLE = "lake.fraud.transactions"

# Watermark của DETECT = created_at - 5s (jobs/sql/00_catalog.sql). Luật event-time chỉ phát candidate khi watermark
# vượt sự kiện cuối, mà luồng chỉ có dữ liệu của smoke thì đứng yên: gửi một giao dịch "đẩy watermark" ở thời điểm
# thật, sau sự kiện cuối ít nhất chừng này (+ độ lệch created_at của generator + lề an toàn).
WATERMARK_DELAY_S = 5
WATERMARK_MARGIN_S = 2

T = TypeVar("T")

class SmokeFailure(Exception):
    def __init__(self, step: str, detail: str) -> None:
        super().__init__(detail)
        self.step = step
        self.detail = detail

@dataclass(frozen=True)
class Scenario:
    run_id: str
    prefix: str
    fraud_accounts: List[str]
    normal_accounts: List[str]
    watermark_account: str
    accounts: List[Account]
    transactions: List[Transaction]

def log(message: str) -> None:
    print("[smoke] " + message, file=sys.stderr, flush=True)

def poll(probe: Callable[[], Optional[T]], timeout_s: float, interval_s: float) -> Optional[T]:
    """Gọi `probe` tới khi nó trả giá trị khác None (trả giá trị đó) hoặc hết `timeout_s` (trả None)."""
    deadline = time.monotonic() + timeout_s
    while True:
        result = probe()
        if result is not None:
            return result
        if time.monotonic() >= deadline:
            return None
        time.sleep(interval_s)

def build_scenario(run_id: str, fraud_count: int, normal_count: int, burst_min_count: int, now: datetime) -> Scenario:
    """Dữ liệu có nhãn cho một lần chạy, dựng bằng generator.

    Mỗi account gian lận nhận đúng một cặp nhỏ -> lớn (`fraud_ratio=1.0` với batch đúng 2 giao dịch/account).
    Account bình thường chỉ nhận giao dịch thường và tổng số dưới `burst_min_count`, nên không account nào chạm
    luật burst; mọi alert của chúng là lỗi của DETECT.
    """
    if fraud_count < 1 or normal_count < 1:
        raise ValueError("cần ít nhất một account gian lận và một account bình thường")
    prefix = "%s-%s-" % (ID_PREFIX, run_id)
    fraud = ["%sfraud%d" % (prefix, i) for i in range(fraud_count)]
    normal = ["%sok%d" % (prefix, i) for i in range(normal_count)]
    watermark = prefix + "wm"
    rng = random.Random(run_id)
    fraud_txs = generator.generate_batch(rng, now, fraud, batch_size=2 * fraud_count, fraud_ratio=1.0)
    normal_txs = generator.generate_batch(
        rng, now, normal, batch_size=max(1, burst_min_count - 1), fraud_ratio=0.0
    )
    accounts = [Account(a, "Smoke %s" % a, "VN", now) for a in fraud + normal + [watermark]]
    return Scenario(run_id, prefix, fraud, normal, watermark, accounts, fraud_txs + normal_txs)

def watermark_pusher(scenario: Scenario, now: datetime) -> Transaction:
    """Một giao dịch thường của account riêng, created_at theo đồng hồ thật tại `now`."""
    rng = random.Random(scenario.run_id + "-wm")
    return generator.generate_batch(rng, now, [scenario.watermark_account], batch_size=1, fraud_ratio=0.0)[0]

def missing_accounts(expected: Sequence[str], rows: Sequence[Sequence[str]]) -> List[str]:
    seen = {row[0] for row in rows}
    return [account for account in expected if account not in seen]

def is_error_verdict(status: str, confidence: str) -> bool:
    """Dòng alerts sinh từ verdict `error` (LLM chưa có kết luận): `review` với confidence 0 hoặc NULL.

    SINK chỉ ánh xạ ra `review` cho decision error/lạ/NULL (jobs/sql/30_alerts.sql); psql -At in NULL thành chuỗi rỗng.
    """
    return status == "review" and (confidence == "" or float(confidence) == 0.0)

def errored_accounts(expected: Sequence[str], rows: Sequence[Sequence[str]]) -> List[str]:
    """Account trong `expected` có dòng alerts nhưng TẤT CẢ đều là verdict error (nhánh LLM hỏng, không phải kết luận)."""
    return [
        account
        for account in expected
        if (own := [row for row in rows if row[0] == account])
        and all(is_error_verdict(row[1], row[2]) for row in own)
    ]

def _like(prefix: str) -> str:
    return "account_id LIKE '%s%%'" % prefix

class Smoke:
    def __init__(self, env: Dict[str, str]) -> None:
        self.user = env.get("POSTGRES_USER", "fraud")
        self.database = env.get("POSTGRES_DB", "fraud")
        self.trino_url = env.get("TRINO_URL", DEFAULT_TRINO_URL).rstrip("/")
        self.alert_timeout_s = float(env.get("SMOKE_ALERT_TIMEOUT_S", DEFAULT_ALERT_TIMEOUT_S))
        self.lake_timeout_s = float(env.get("SMOKE_LAKE_TIMEOUT_S", DEFAULT_LAKE_TIMEOUT_S))
        self.interval_s = float(env.get("SMOKE_POLL_INTERVAL_S", DEFAULT_POLL_INTERVAL_S))
        self.fraud_count = int(env.get("SMOKE_FRAUD_ACCOUNTS", DEFAULT_FRAUD_ACCOUNTS))
        self.normal_count = int(env.get("SMOKE_NORMAL_ACCOUNTS", DEFAULT_NORMAL_ACCOUNTS))
        self.burst_min_count = int(env["BURST_MIN_COUNT"])

    # --- Postgres ---------------------------------------------------------------------------------------------

    def pg(self, sql: str) -> List[List[str]]:
        return generator.query_rows(sql, user=self.user, database=self.database)

    def pg_count(self, table: str, prefix: str) -> int:
        return int(self.pg("SELECT count(*) FROM %s WHERE %s" % (table, _like(prefix)))[0][0])

    def alert_rows(self, prefix: str) -> List[List[str]]:
        return self.pg(
            "SELECT account_id, status, confidence FROM shop.alerts WHERE %s ORDER BY account_id" % _like(prefix)
        )

    def cleanup(self, prefix: str) -> None:
        """Xoá dòng Postgres của lần chạy (alerts, giao dịch, account); chỉ chạm đúng tiền tố."""
        generator.write_sql(
            "DELETE FROM shop.alerts WHERE {w};\nDELETE FROM shop.transactions WHERE {w};\n"
            "DELETE FROM shop.accounts WHERE {w};\n".format(w=_like(prefix)),
            user=self.user,
            database=self.database,
        )

    # --- Trino ------------------------------------------------------------------------------------------------

    def trino_scalar(self, sql: str) -> int:
        request = urllib.request.Request(
            self.trino_url + "/v1/statement", data=sql.encode("utf-8"), method="POST", headers={"X-Trino-User": TRINO_USER}
        )
        rows: List[List[object]] = []
        while True:
            with urllib.request.urlopen(request, timeout=TRINO_HTTP_TIMEOUT_S) as response:
                page = json.loads(response.read().decode("utf-8"))
            if "error" in page:
                raise RuntimeError("Trino: " + page["error"].get("message", "lỗi không rõ"))
            rows += page.get("data", [])
            if "nextUri" not in page:
                break
            time.sleep(TRINO_POLL_PAUSE_S)
            request = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": TRINO_USER})
        return int(rows[0][0])

    # --- Bước -------------------------------------------------------------------------------------------------

    def seed(self, scenario: Scenario) -> None:
        log("seed: %d account gian lận, %d bình thường, %d giao dịch (tiền tố %s)" % (
            len(scenario.fraud_accounts), len(scenario.normal_accounts), len(scenario.transactions), scenario.prefix))
        try:
            generator.write_sql(generator.accounts_sql(scenario.accounts), user=self.user, database=self.database)
            generator.write_sql(generator.transactions_sql(scenario.transactions), user=self.user, database=self.database)
            settle_s = WATERMARK_DELAY_S + math.ceil(generator.EVENT_JITTER_MS / 1000) + WATERMARK_MARGIN_S
            log("seed: chờ %ds rồi gửi giao dịch đẩy watermark của DETECT" % settle_s)
            time.sleep(settle_s)
            pusher = watermark_pusher(scenario, datetime.now(timezone.utc))
            generator.write_sql(generator.transactions_sql([pusher]), user=self.user, database=self.database)
        except RuntimeError as exc:
            raise SmokeFailure(STEP_SEED, str(exc))

    def wait_fraud_alerts(self, scenario: Scenario) -> None:
        started = time.monotonic()
        last: List[List[str]] = []

        def probe() -> Optional[List[List[str]]]:
            nonlocal last
            last = self.alert_rows(scenario.prefix)
            return last if not missing_accounts(scenario.fraud_accounts, last) else None

        rows = poll(probe, self.alert_timeout_s, self.interval_s)
        if rows is None:
            raise SmokeFailure(STEP_ALERTS, "sau %.0fs thiếu dòng alerts cho %s; hiện có: %r" % (
                self.alert_timeout_s, missing_accounts(scenario.fraud_accounts, last), last))
        log("fraud-alerts: đủ dòng sau %.0fs" % (time.monotonic() - started))
        for account, status, confidence in rows:
            log("  %s -> status=%s confidence=%s" % (account, status, confidence or "NULL"))
        errored = errored_accounts(scenario.fraud_accounts, rows)
        if errored:
            raise SmokeFailure(STEP_ALERTS, "chỉ có verdict error (review, confidence 0/NULL) cho %s: nhánh LLM hỏng "
                               "(kiểm litellm / khoá upstream); hiện có: %r" % (errored, rows))

    def wait_lake_parity(self, scenario: Scenario) -> None:
        expected = self.pg_count("shop.transactions", scenario.prefix)
        if expected == 0:
            raise SmokeFailure(STEP_LAKE, "Postgres không có giao dịch nào với tiền tố %s (run-id sai hoặc đã dọn)" % scenario.prefix)
        started = time.monotonic()
        last_seen: Optional[int] = None
        last_error = ""

        def probe() -> Optional[int]:
            nonlocal last_seen, last_error
            try:
                last_seen = self.trino_scalar(
                    "SELECT count(*) FROM %s WHERE %s" % (LAKE_TABLE, _like(scenario.prefix)))
            except (urllib.error.URLError, OSError, RuntimeError) as exc:
                last_error = str(exc)  # Trino còn khởi động / lỗi thoáng qua: thử lại tới hết hạn
                return None
            return last_seen if last_seen == expected else None

        if poll(probe, self.lake_timeout_s, self.interval_s) is None:
            raise SmokeFailure(STEP_LAKE, "sau %.0fs Trino %s có %s dòng, Postgres có %d%s" % (
                self.lake_timeout_s, LAKE_TABLE, "chưa đọc được" if last_seen is None else last_seen, expected,
                "; lỗi Trino gần nhất: " + last_error if last_error else ""))
        log("lake-parity: Trino = Postgres = %d dòng sau %.0fs" % (expected, time.monotonic() - started))

    def check_normal_quiet(self, scenario: Scenario) -> None:
        rows = [row for row in self.alert_rows(scenario.prefix) if row[0] in scenario.normal_accounts + [scenario.watermark_account]]
        if rows:
            raise SmokeFailure(STEP_QUIET, "account bình thường có dòng alerts (DETECT bắn nhầm): %r" % rows)
        log("normal-quiet: account bình thường không có dòng alerts")

    def run(self, phase: str, run_id: str) -> None:
        scenario = build_scenario(run_id, self.fraud_count, self.normal_count, self.burst_min_count, datetime.now(timezone.utc))
        failed = True
        try:
            if phase in ("all", "alerts"):
                self.seed(scenario)
                self.wait_fraud_alerts(scenario)
            if phase in ("all", "lake"):
                self.wait_lake_parity(scenario)
                self.check_normal_quiet(scenario)
            failed = False
        finally:
            if failed or phase in ("all", "lake"):
                log("dọn dẹp dòng Postgres của %s" % scenario.prefix)
                self.cleanup(scenario.prefix)

def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--phase", choices=PHASES, default="all", help="all = cả hai nửa (mặc định)")
    parser.add_argument("--run-id", default=None, help="định danh lần chạy (bắt buộc với --phase lake: dùng lại id của nửa alerts)")
    args = parser.parse_args(argv)
    if args.phase == "lake" and not args.run_id:
        parser.error("--phase lake cần --run-id của nửa alerts")
    run_id = args.run_id or "%08x" % random.SystemRandom().getrandbits(32)
    if not RUN_ID_PATTERN.match(run_id):
        parser.error("--run-id chỉ gồm chữ và số (4-32 ký tự)")

    started = time.monotonic()
    try:
        Smoke(build_env()).run(args.phase, run_id)
    except SmokeFailure as failure:
        print("FAIL %s" % failure.step)
        print("[smoke] %s" % failure.detail, file=sys.stderr)
        return 1
    except (RuntimeError, OSError) as exc:  # psql/docker/Trino không truy cập được ngoài các bước đã bọc
        print("FAIL environment")
        print("[smoke] %s" % exc, file=sys.stderr)
        return 1
    elapsed = time.monotonic() - started
    if args.phase == "alerts":
        print("SMOKE PHASE alerts OK run_id=%s (%.0fs)" % (run_id, elapsed))
    else:
        print("SMOKE OK (%.0fs)" % elapsed)
    return 0

if __name__ == "__main__":
    sys.exit(main())
