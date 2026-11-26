"""E2E cho Job DETECT (Task 5): cần stack chạy + job DETECT đang RUNNING.

Không có SQL Gateway / Postgres thì skip. Job DETECT chưa chạy thì FAIL (đó là thứ đang test).
Nộp job DETECT:
    python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/20_detect.sql

Cách cô lập: mọi account/giao dịch tự viết của test mang tiền tố `t5-<epoch>-`, kết quả đọc từ
`fluss.fraud.candidates` lọc theo tiền tố đó. Cuối module test xoá các dòng của mình trong Postgres
(giao dịch rồi account). Bảng log Fluss không xoá được dòng: giao dịch và candidate của test còn lại
trong `fluss.fraud.transactions` / `candidates` (và Iceberg sau khi tiering), mỗi lần chạy khoảng 40 dòng,
luôn dưới tiền tố `t5-` để chặng sau có thể lọc bỏ.

Thời gian sự kiện: DETECT dùng event time (watermark = created_at - 5s). Test KHÔNG sửa created_at và
KHÔNG đẩy về tương lai: mọi sự kiện lấy theo đồng hồ thật (created_at trong ~3s quanh now, như generator
đang chạy sống, chèn theo đúng thứ tự generator trả về). Luật event-time chỉ phát ra khi watermark vượt qua
sự kiện, nên cuối cùng test chèn một giao dịch "đẩy watermark" tại thời điểm thật sau đó >= 5s (không phải
thời gian tương lai).
"""

from __future__ import annotations

import dataclasses
import json
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Tuple

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts import generator  # noqa: E402
from scripts.generator import Account, Transaction  # noqa: E402
from scripts.run_sql import Gateway, build_env, split_statements  # noqa: E402

CATALOG_SQL = REPO_ROOT / "jobs" / "sql" / "00_catalog.sql"
BOUNDED = "/*+ OPTIONS('scan.startup.mode'='earliest','scan.bounded.mode'='latest-offset') */"
POSITIVE_KINDS = ("INSERT", "UPDATE_AFTER")
READ_TIMEOUT_S = 60.0
# Chờ tối đa cho DETECT xử lý hết dữ liệu test (watermark phải vượt cửa sổ của luật burst).
DETECT_DEADLINE_S = 300.0
POLL_INTERVAL_S = 8.0
# Sau khi đủ candidate mong đợi, chờ thêm để candidate trùng (nếu có) kịp xuất hiện.
SETTLE_S = 20.0
# Watermark = created_at - 5s (00_catalog.sql); giao dịch đẩy watermark phải sau sự kiện cuối ít nhất chừng này.
WATERMARK_DELAY_S = 5
WATERMARK_MARGIN_S = 2
# Bước thời gian giữa các giao dịch của một kịch bản tự viết (mili-giây); khác nhau để không trùng ms (OVER RANGE).
STEP_MS = 250
# Số giao dịch burst vượt ngưỡng: đợt này nằm gọn trong hai cửa sổ HOP chồng nhau (cách luật cũ ra hai candidate).
BURST_EXTRA = 3
NORMAL_AMOUNT = Decimal("20000.00")
UNKNOWN_SMALL = Decimal("500.00")
UNKNOWN_LARGE = Decimal("6000000.00")
LABELED_ACCOUNTS = 4
LABELED_BATCH = 10
LABELED_FRAUD_RATIO = 0.5

def _ts(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


class Sql:
    """Một session SQL Gateway có catalog Fluss; đọc bảng Fluss kiểu bounded."""

    def __init__(self, url: str) -> None:
        self.gw = Gateway(url)
        self.sid = self.gw.open_session()  # lỗi kết nối nổi ra đây (URLError/OSError)
        self.env = build_env()

    def init_catalog(self) -> None:
        """Statement lỗi ném RuntimeError: không được skip, test phải fail to."""
        self.run("SET 'table.local-time-zone' = 'UTC'")
        for stmt in split_statements(CATALOG_SQL.read_text(encoding="utf-8")):
            self.run(stmt)

    def run(self, stmt: str) -> List[List[object]]:
        oid = self.gw.execute(self.sid, stmt)
        return list(self.gw.rows(self.sid, oid, READ_TIMEOUT_S))

    def rows(self, query: str) -> List[List[object]]:
        """Dòng dương của changelog (gateway trả kind dạng INSERT/UPDATE_AFTER); COUNT/MAX: phần tử cuối là giá trị cuối."""
        return [row[1:] for row in self.run(query) if row[0] in POSITIVE_KINDS]

    def close(self) -> None:
        self.gw.close_session(self.sid)

def _pg_user_db(env: Dict[str, str]) -> Tuple[str, str]:
    return env.get("POSTGRES_USER", "fraud"), env.get("POSTGRES_DB", "fraud")

@pytest.fixture(scope="module")
def sql():
    env = build_env()
    url = env.get("SQL_GATEWAY_URL", "http://localhost:18083")
    try:
        session = Sql(url)
    except (urllib.error.URLError, OSError) as exc:
        pytest.skip("SQL Gateway %s không truy cập được: %s" % (url, exc))
    session.init_catalog()
    user, database = _pg_user_db(env)
    try:
        generator.write_sql("SELECT 1;\n", user=user, database=database)
    except RuntimeError as exc:
        pytest.skip("Postgres (docker compose) không truy cập được: %s" % exc)
    yield session
    session.close()

def _require_detect_running(env: Dict[str, str]) -> None:
    rest = env.get("FLINK_REST_URL", "http://localhost:18081")
    try:
        with urllib.request.urlopen(rest + "/jobs/overview", timeout=10) as resp:
            jobs = json.loads(resp.read().decode("utf-8"))["jobs"]
    except (urllib.error.URLError, OSError) as exc:
        pytest.skip("Flink REST %s không truy cập được: %s" % (rest, exc))
    running = [j for j in jobs if j["state"] == "RUNNING" and "fraud-detect" == j["name"]]
    if not running:
        pytest.fail("không có job DETECT RUNNING (pipeline.name=fraud-detect); nộp 00_catalog.sql + 20_detect.sql")


def _insert_pg(accounts: List[Account], txs: List[Transaction], env: Dict[str, str]) -> None:
    user, db = _pg_user_db(env)
    if accounts:
        generator.write_sql(generator.accounts_sql(accounts), user=user, database=db)
    generator.write_sql(generator.transactions_sql(txs), user=user, database=db)


@dataclasses.dataclass
class Scenario:
    prefix: str
    labeled_large_ids: Dict[str, str]  # large tx id -> account_id
    labeled_names: Dict[str, str]  # account_id -> name
    unknown_account: str
    replay_pair_account: str
    replay_group_account: str
    burst_account: str
    burst_min: int
    candidates: List[Dict[str, object]]


def _tx(prefix: str, n: int, account: str, amount: Decimal, at: datetime) -> Transaction:
    return Transaction(
        transaction_id="tx-%s-%d" % (prefix, n),
        account_id=account,
        amount=amount,
        merchant="shopee",
        country="VN",
        created_at=at,
    )


def _cleanup_pg(prefix: str, env: Dict[str, str]) -> None:
    """Xoá dòng Postgres của test (Debezium bỏ qua delete của transactions; accounts thì xoá cả bên Fluss PK)."""
    user, db = _pg_user_db(env)
    generator.write_sql(
        "DELETE FROM shop.transactions WHERE account_id LIKE '%s-%%';\n"
        "DELETE FROM shop.accounts WHERE account_id LIKE '%s-%%';\n" % (prefix, prefix),
        user=user,
        database=db,
    )

@pytest.fixture(scope="module")
def scenario(sql: Sql):
    env = sql.env
    _require_detect_running(env)
    burst_min = int(env["BURST_MIN_COUNT"])

    base = datetime.now(timezone.utc).replace(microsecond=0)
    seed = int(base.timestamp())
    prefix = "t5-%d" % seed
    # Mọi created_at tự viết nằm trong [base - 2s, base]: cùng cỡ với generator đang chạy sống, không tương lai.
    t0 = base - timedelta(seconds=2)

    def at(i: int) -> datetime:
        return t0 + timedelta(milliseconds=i * STEP_MS)

    # 1. Dữ liệu generator NGUYÊN BẢN (không sửa created_at): đo recall trên chính đầu ra của nó.
    rng = random.Random(seed)
    names = [Account("%s-l%d" % (prefix, i), "Khach test %d" % i, "VN", base) for i in range(LABELED_ACCOUNTS)]
    labeled_txs = generator.generate_batch(
        rng, base, [a.account_id for a in names], batch_size=LABELED_BATCH, fraud_ratio=LABELED_FRAUD_RATIO
    )
    fraud = [t for t in labeled_txs if t.is_fraud]
    labeled_large: Dict[str, str] = {t.transaction_id: t.account_id for t in fraud if t.amount > generator.LARGE_AMOUNT}
    assert labeled_large, "generator không sinh cặp gian lận có nhãn"

    # 2. Account không có trong accounts: cặp nhỏ -> lớn.
    unknown = "%s-ghost" % prefix
    unknown_txs = [_tx(prefix, 1, unknown, UNKNOWN_SMALL, at(1)), _tx(prefix, 2, unknown, UNKNOWN_LARGE, at(2))]

    # 3. Replay: một cặp gian lận + một nhóm dưới ngưỡng burst; sau đó ghi lại đúng các dòng này vào Fluss.
    r_pair, r_group = "%s-rpair" % prefix, "%s-rgroup" % prefix
    replay_accounts = [Account(r_pair, "Replay pair", "VN", base), Account(r_group, "Replay group", "VN", base)]
    replay_txs = [_tx(prefix, 10, r_pair, UNKNOWN_SMALL, at(3)), _tx(prefix, 11, r_pair, UNKNOWN_LARGE, at(4))] + [
        _tx(prefix, 20 + i, r_group, NORMAL_AMOUNT, at(5 + i)) for i in range(burst_min - 1)
    ]

    # 4. Burst dài hơn ngưỡng: burst_min + BURST_EXTRA giao dịch trong ~2s. Với HOP 60s/30s đợt này nằm trong
    #    hai cửa sổ chồng nhau; luật phải ra đúng một candidate (giao dịch thứ burst_min).
    burst = "%s-burst" % prefix
    burst_accounts = [Account(burst, "Burst", "VN", base)]
    burst_txs = [_tx(prefix, 40 + i, burst, NORMAL_AMOUNT, at(i)) for i in range(burst_min + BURST_EXTRA)]

    all_accounts = names + replay_accounts + burst_accounts
    all_txs = sorted(labeled_txs + unknown_txs + replay_txs + burst_txs, key=lambda t: t.created_at)
    _insert_pg(all_accounts, all_txs, env)
    try:
        yield _run_scenario(
            sql, env, prefix, base, replay_txs, burst_min, labeled_large, {a.account_id: a.name for a in names},
            unknown, r_pair, r_group, burst,
        )
    finally:
        _cleanup_pg(prefix, env)

def _run_scenario(
    sql: Sql,
    env: Dict[str, str],
    prefix: str,
    base: datetime,
    replay_txs: List[Transaction],
    burst_min: int,
    labeled_large: Dict[str, str],
    names: Dict[str, str],
    unknown: str,
    r_pair: str,
    r_group: str,
    burst: str,
) -> Scenario:
    # Đợi CDC đưa nhóm replay vào Fluss rồi ghi lại các dòng đó (bản sao cùng transaction_id).
    replay_ids = ",".join("'%s'" % t.transaction_id for t in replay_txs)
    deadline = time.monotonic() + DETECT_DEADLINE_S
    while time.monotonic() < deadline:
        got = sql.rows(
            "SELECT COUNT(*) FROM fluss.fraud.transactions %s WHERE transaction_id IN (%s)" % (BOUNDED, replay_ids)
        )
        if got and int(got[-1][0]) >= len(replay_txs):
            break
        time.sleep(POLL_INTERVAL_S)
    else:
        pytest.fail("CDC không đưa nhóm replay vào Fluss trong %.0fs" % DETECT_DEADLINE_S)
    sql.run(
        "INSERT INTO fluss.fraud.transactions SELECT * FROM fluss.fraud.transactions %s WHERE transaction_id IN (%s)"
        % (BOUNDED, replay_ids)
    )
    # Giao dịch đẩy watermark: thời điểm thật hiện tại (đã > 5s sau sự kiện cuối vì ta vừa chờ CDC); không tương lai.
    pusher_at = datetime.now(timezone.utc)
    earliest_push = base + timedelta(seconds=WATERMARK_DELAY_S + WATERMARK_MARGIN_S)
    if pusher_at < earliest_push:
        time.sleep((earliest_push - pusher_at).total_seconds())
        pusher_at = datetime.now(timezone.utc)
    _insert_pg([], [_tx(prefix, 99, "%s-pusher" % prefix, NORMAL_AMOUNT, pusher_at)], env)

    def read() -> List[Dict[str, object]]:
        rows = sql.rows(
            "SELECT candidate_id, rule, account_id, account_name, evidence FROM fluss.fraud.candidates %s "
            "WHERE account_id LIKE '%s-%%'" % (BOUNDED, prefix)
        )
        keys = ("candidate_id", "rule", "account_id", "account_name", "evidence")
        return [dict(zip(keys, r)) for r in rows]

    def have_all(cands: List[Dict[str, object]]) -> bool:
        triggers = {json.loads(c["evidence"]).get("large_transaction_id") for c in cands if c["rule"] == "small_then_large"}
        rules_by_acc = {(c["account_id"], c["rule"]) for c in cands}
        return (
            set(labeled_large) <= triggers
            and (unknown, "small_then_large") in rules_by_acc
            and (r_pair, "small_then_large") in rules_by_acc
            and (burst, "burst_count") in rules_by_acc
        )

    deadline = time.monotonic() + DETECT_DEADLINE_S
    cands: List[Dict[str, object]] = []
    while time.monotonic() < deadline:
        cands = read()
        if have_all(cands):
            break
        time.sleep(POLL_INTERVAL_S)
    time.sleep(SETTLE_S)
    cands = read()  # lần đọc cuối sau khi lắng, để thấy candidate trùng nếu có
    return Scenario(
        prefix=prefix,
        labeled_large_ids=labeled_large,
        labeled_names=names,
        unknown_account=unknown,
        replay_pair_account=r_pair,
        replay_group_account=r_group,
        burst_account=burst,
        burst_min=burst_min,
        candidates=cands,
    )

def _evidence(c: Dict[str, object]) -> Dict[str, object]:
    return json.loads(str(c["evidence"]))


def test_labeled_fraud_becomes_candidate(scenario: Scenario) -> None:
    """Mỗi cặp nhỏ -> lớn có nhãn từ generator phải ra candidate, trigger là giao dịch lớn."""
    by_trigger = {
        _evidence(c)["large_transaction_id"]: c for c in scenario.candidates if c["rule"] == "small_then_large"
    }
    missing = set(scenario.labeled_large_ids) - set(by_trigger)
    assert not missing, "cặp gian lận có nhãn không ra candidate: %s" % sorted(missing)
    for tx_id, account in scenario.labeled_large_ids.items():
        cand = by_trigger[tx_id]
        assert cand["account_id"] == account
        assert cand["account_name"] == scenario.labeled_names[account]


def test_no_duplicate_candidate_on_replay(scenario: Scenario) -> None:
    """Ghi lại cùng giao dịch vào Fluss (replay) không tạo thêm candidate và không làm đếm đôi."""
    pair = [c for c in scenario.candidates if c["account_id"] == scenario.replay_pair_account]
    assert len(pair) == 1, "cặp bị replay phải ra đúng 1 candidate, thực tế %d: %s" % (len(pair), pair)
    group = [c for c in scenario.candidates if c["account_id"] == scenario.replay_group_account]
    assert not group, "nhóm dưới ngưỡng burst bị đếm đôi sau replay: %s" % group
    ids = [c["candidate_id"] for c in scenario.candidates]
    assert len(ids) == len(set(ids)), "candidate_id trùng: %s" % ids


def test_unknown_account_still_emits(scenario: Scenario) -> None:
    got = [c for c in scenario.candidates if c["account_id"] == scenario.unknown_account]
    assert len(got) == 1, got
    assert got[0]["account_name"] == ""


def test_burst_count_one_candidate_per_burst(scenario: Scenario) -> None:
    """Đợt burst nằm trong hai cửa sổ HOP chồng nhau chỉ được ra MỘT candidate, trigger là giao dịch thứ burst_min."""
    got = [c for c in scenario.candidates if c["account_id"] == scenario.burst_account and c["rule"] == "burst_count"]
    assert len(got) == 1, "burst %d+%d giao dịch phải ra đúng 1 candidate, thực tế %d: %s" % (
        scenario.burst_min, BURST_EXTRA, len(got), got,
    )
    evidence = _evidence(got[0])
    assert int(evidence["count"]) == scenario.burst_min
    assert evidence["trigger_transaction_id"] == "tx-%s-%d" % (scenario.prefix, 40 + scenario.burst_min - 1)

def test_same_transaction_never_two_candidates_per_rule(scenario: Scenario) -> None:
    """Một giao dịch trigger không được sinh hai candidate cho cùng một luật."""
    keys = []
    for c in scenario.candidates:
        ev = _evidence(c)
        trigger = ev.get("large_transaction_id") if c["rule"] == "small_then_large" else ev.get("trigger_transaction_id")
        keys.append((c["rule"], trigger))
    assert len(keys) == len(set(keys)), "trigger trùng giữa các candidate: %s" % keys
