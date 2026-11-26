"""E2E cho Job DETECT (Task 5): cần stack chạy + job DETECT đang RUNNING.

Không có SQL Gateway / Postgres thì skip. Job DETECT chưa chạy thì FAIL (đó là thứ đang test).
Nộp job DETECT:
    python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/20_detect.sql

Cách cô lập: mọi account/giao dịch của test mang tiền tố `t5-<epoch>-`, kết quả đọc từ
`fluss.fraud.candidates` lọc theo tiền tố đó; seed khác nhau mỗi lần chạy (id không đụng
`ON CONFLICT DO NOTHING` của Postgres).

Thời gian sự kiện: DETECT dùng event time (watermark = created_at - 5s). Generator gán
created_at = now - ngẫu nhiên tới 1 giờ nên từ batch thứ hai trở đi bị coi là trễ, vì vậy test
gắn lại created_at theo một mốc tăng đơn điệu (sau mọi created_at đã có trong Fluss). Hệ quả:
mỗi lần chạy đẩy watermark của stream về phía trước ~vài chục giây.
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
from typing import Dict, List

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
# Khoảng cách giữa các sự kiện trong một kịch bản (giây) và mốc "đẩy watermark" sau cùng.
PAIR_GAP_S = 3
WATERMARK_MARGIN_S = 15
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
        self.sid = self.gw.open_session()
        self.env = build_env()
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


@pytest.fixture(scope="module")
def sql():
    env = build_env()
    url = env.get("SQL_GATEWAY_URL", "http://localhost:18083")
    try:
        session = Sql(url)
    except (urllib.error.URLError, OSError, RuntimeError) as exc:
        pytest.skip("SQL Gateway %s không truy cập được: %s" % (url, exc))
    try:
        generator.write_sql("SELECT 1;\n", user=env.get("POSTGRES_USER", "fraud"), database=env.get("POSTGRES_DB", "fraud"))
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
    user, db = env.get("POSTGRES_USER", "fraud"), env.get("POSTGRES_DB", "fraud")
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


@pytest.fixture(scope="module")
def scenario(sql: Sql) -> Scenario:
    env = sql.env
    _require_detect_running(env)
    burst_min = int(env["BURST_MIN_COUNT"])
    window_s = int(env["BURST_WINDOW_SIZE_SECONDS"]) + int(env["BURST_WINDOW_SLIDE_SECONDS"])

    # Mốc thời gian đơn điệu: sau mọi created_at đã có trong Fluss, để không bị coi là trễ.
    latest = sql.rows("SELECT MAX(created_at) FROM fluss.fraud.transactions " + BOUNDED)
    newest = datetime.strptime(str(latest[-1][0])[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc) if latest and latest[-1][0] else None
    base = max(datetime.now(timezone.utc), (newest or datetime.min.replace(tzinfo=timezone.utc)) + timedelta(seconds=1)).replace(microsecond=0)
    seed = int(base.timestamp())
    prefix = "t5-%d" % seed

    # 1. Nhãn gian lận từ generator (cùng seed -> cùng id), gắn lại thời gian.
    rng = random.Random(seed)
    names = [Account("%s-l%d" % (prefix, i), "Khach test %d" % i, "VN", base) for i in range(LABELED_ACCOUNTS)]
    batch = generator.generate_batch(
        rng, base, [a.account_id for a in names], batch_size=LABELED_BATCH, fraud_ratio=LABELED_FRAUD_RATIO
    )
    labeled_txs: List[Transaction] = []
    labeled_large: Dict[str, str] = {}
    fraud = [t for t in batch if t.is_fraud]
    normal = [t for t in batch if not t.is_fraud]
    for k in range(0, len(fraud), 2):
        small, large = fraud[k], fraud[k + 1]
        start = base + timedelta(seconds=(k // 2) * 10)
        labeled_txs.append(dataclasses.replace(small, created_at=start))
        labeled_txs.append(dataclasses.replace(large, created_at=start + timedelta(seconds=PAIR_GAP_S)))
        labeled_large[large.transaction_id] = large.account_id
    for i, t in enumerate(normal):
        labeled_txs.append(dataclasses.replace(t, created_at=base + timedelta(seconds=1 + i)))
    assert labeled_large, "generator không sinh cặp gian lận có nhãn"

    # 2. Account không có trong accounts: cặp nhỏ -> lớn.
    unknown = "%s-ghost" % prefix
    unknown_txs = [
        _tx(prefix, 1, unknown, UNKNOWN_SMALL, base + timedelta(seconds=2)),
        _tx(prefix, 2, unknown, UNKNOWN_LARGE, base + timedelta(seconds=2 + PAIR_GAP_S)),
    ]

    # 3. Replay: một cặp gian lận + một nhóm dưới ngưỡng burst; sau đó ghi lại đúng các dòng này vào Fluss.
    r_pair, r_group = "%s-rpair" % prefix, "%s-rgroup" % prefix
    replay_accounts = [Account(r_pair, "Replay pair", "VN", base), Account(r_group, "Replay group", "VN", base)]
    replay_txs = [
        _tx(prefix, 10, r_pair, UNKNOWN_SMALL, base + timedelta(seconds=3)),
        _tx(prefix, 11, r_pair, UNKNOWN_LARGE, base + timedelta(seconds=3 + PAIR_GAP_S)),
    ] + [_tx(prefix, 20 + i, r_group, NORMAL_AMOUNT, base + timedelta(seconds=4 + i)) for i in range(burst_min - 1)]

    # 4. Burst: đúng `burst_min` giao dịch nhỏ trong vài giây.
    burst = "%s-burst" % prefix
    burst_accounts = [Account(burst, "Burst", "VN", base)]
    burst_txs = [_tx(prefix, 40 + i, burst, NORMAL_AMOUNT, base + timedelta(seconds=5 + i)) for i in range(burst_min)]

    # Giao dịch đẩy watermark qua mọi cửa sổ của test.
    pusher = _tx(prefix, 99, "%s-pusher" % prefix, NORMAL_AMOUNT, base + timedelta(seconds=10 + window_s + WATERMARK_MARGIN_S))

    all_accounts = names + replay_accounts + burst_accounts
    # Postgres/CDC giữ thứ tự chèn; watermark chỉ trễ 5s nên phải chèn theo created_at tăng dần,
    # nếu không giao dịch của kịch bản sau bị coi là trễ và bị luật bỏ qua.
    _insert_pg(all_accounts, sorted(labeled_txs + unknown_txs + replay_txs + burst_txs, key=lambda t: t.created_at), env)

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
    _insert_pg([], [pusher], env)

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
        labeled_names={a.account_id: a.name for a in names},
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


def test_burst_count_candidate(scenario: Scenario) -> None:
    got = [c for c in scenario.candidates if c["account_id"] == scenario.burst_account and c["rule"] == "burst_count"]
    assert got, "burst %d giao dịch không ra candidate" % scenario.burst_min
    assert len({c["candidate_id"] for c in got}) == len(got)
    assert int(_evidence(got[0])["count"]) >= scenario.burst_min
