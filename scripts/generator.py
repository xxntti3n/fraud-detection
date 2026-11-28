#!/usr/bin/env python3
"""Bộ sinh dữ liệu nguồn cho flow v2: `shop.accounts` + `shop.transactions`.

Postgres là nguồn duy nhất; Flink CDC đọc thay đổi qua publication
`shop_publication` (xem `deploy/postgres/init/02-source.sql`). Máy chạy không
có `psycopg` nên script ghi bằng `psql` qua `docker compose exec`.

Mẫu gian lận có nhãn: một giao dịch nhỏ (< `SMALL_AMOUNT`) rồi một giao dịch
lớn (> `LARGE_AMOUNT`) trên cùng account, cách nhau dưới `EVENT_JITTER_MS`. Nhãn
`Transaction.is_fraud` chỉ dùng để đo recall ở test Task 5, KHÔNG ghi vào DB.

Thời gian sự kiện: `created_at` của mỗi giao dịch nằm trong [now - EVENT_JITTER_MS, now].
Job DETECT dùng event time với watermark `created_at - 5s` (jobs/sql/00_catalog.sql), nên độ lệch
phải nhỏ hơn 5s thì dữ liệu của stream sống không bị coi là trễ và bị luật bỏ qua.

Cùng seed cho cùng `transaction_id`; chạy lại upsert theo PK nên số dòng không
tăng khi dữ liệu không đổi.
"""

from __future__ import annotations

import argparse
import os
import random
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

# Ngưỡng của mẫu gian lận "nhỏ rồi lớn" (đơn vị VND, lưu numeric(12,2)).
SMALL_AMOUNT = 1000
LARGE_AMOUNT = 5_000_000
# Số giao dịch mỗi batch và số account seed mặc định.
BATCH_SIZE = 200
DEFAULT_ACCOUNTS = 20
# Giao dịch/giây giữa hai batch; 0 = không chờ.
DEFAULT_RATE = 10.0
# Tỉ lệ account nhận một cặp gian lận trong mỗi batch.
DEFAULT_FRAUD_RATIO = 0.05
FRAUD_LABEL = True
# Độ lệch tối đa của created_at so với `now` (ms). Phải nhỏ hơn watermark delay của bảng
# fluss.fraud.transactions (5s, jobs/sql/00_catalog.sql); cặp gian lận cũng nằm trọn trong khoảng này.
EVENT_JITTER_MS = 2000

MIN_AMOUNT = 1
MAX_FRAUD_AMOUNT = LARGE_AMOUNT * 2
MIN_NORMAL_AMOUNT = 10_000
MAX_NORMAL_AMOUNT = 2_000_000

COUNTRIES = ("VN", "SG", "TH", "MY", "ID")
MERCHANTS = ("shopee", "lazada", "tiki", "grab", "be", "vinmart", "cgv", "tiki-pay")

CENT = Decimal("0.01")
_ID_BITS = 64
_REPO_ROOT = Path(__file__).resolve().parents[1]
_COMPOSE_FILE = _REPO_ROOT / "deploy" / "docker-compose.yml"
_ENV_FILE = _REPO_ROOT / "deploy" / ".env"
_POSTGRES_SERVICE = "postgres"
# WORKAROUND(compose requires NINEROUTER_API_KEY even for psql/config-only calls, remove when the variable is only required by the litellm service via a profile)
COMPOSE_PLACEHOLDER_KEY = "dummy"


@dataclass(frozen=True)
class Account:
    account_id: str
    name: str
    country: str
    updated_at: datetime


@dataclass(frozen=True)
class Transaction:
    transaction_id: str
    account_id: str
    amount: Decimal
    merchant: str
    country: str
    created_at: datetime
    is_fraud: bool = False


def _amount(rng: random.Random, low: int, high: int) -> Decimal:
    """Số tiền ngẫu nhiên trong [low, high) đồng, chính xác tới cent."""
    return (Decimal(rng.randrange(low * 100, high * 100)) / 100).quantize(CENT)


def _make_transaction(
    rng: random.Random,
    account_id: str,
    amount: Decimal,
    created_at: datetime,
    *,
    is_fraud: bool = False,
) -> Transaction:
    return Transaction(
        transaction_id=f"tx-{rng.getrandbits(_ID_BITS):0{_ID_BITS // 4}x}",
        account_id=account_id,
        amount=amount,
        merchant=rng.choice(MERCHANTS),
        country=rng.choice(COUNTRIES),
        created_at=created_at,
        is_fraud=is_fraud,
    )


def generate_accounts(rng: random.Random, count: int, now: datetime) -> list[Account]:
    """Account seed tất định theo thứ tự; chạy lại chỉ upsert, không đổi id."""
    if count < 1:
        raise ValueError("count phải >= 1")
    return [
        Account(
            account_id=f"acc-{index:03d}",
            name=f"Khach hang {index:03d}",
            country=rng.choice(COUNTRIES),
            updated_at=now,
        )
        for index in range(count)
    ]


def generate_batch(
    rng: random.Random,
    now: datetime,
    accounts: list[str],
    *,
    batch_size: int = BATCH_SIZE,
    fraud_ratio: float = DEFAULT_FRAUD_RATIO,
) -> list[Transaction]:
    """Sinh `batch_size` giao dịch (created_at trong [now - EVENT_JITTER_MS, now]), gồm các cặp gian lận có nhãn.

    Ba tham số đầu là interface cố định (brief Task 2). `batch_size` và
    `fraud_ratio` là keyword-only có default để CLI truyền `--fraud-ratio`
    mà không cần biến toàn cục.
    """
    if not accounts:
        raise ValueError("accounts phải có ít nhất một phần tử")
    if batch_size < 1:
        raise ValueError("batch_size phải >= 1")
    if not 0.0 <= fraud_ratio <= 1.0:
        raise ValueError("fraud_ratio phải trong [0, 1]")

    pair_count = round(len(accounts) * fraud_ratio)
    if fraud_ratio > 0:
        # Batch có fraud phải có ít nhất một cặp để đo recall; ratio 0 thì không.
        pair_count = max(1, pair_count)
    pair_count = min(pair_count, batch_size // 2, len(accounts))

    transactions: list[Transaction] = []
    # Mỗi cặp một account riêng: hai cặp xen kẽ trên cùng account làm MATCH_RECOGNIZE bỏ sót cặp.
    for account_id in rng.sample(accounts, pair_count):
        gap_ms = rng.randint(1, EVENT_JITTER_MS)
        small_at = now - timedelta(milliseconds=rng.randint(gap_ms, EVENT_JITTER_MS))
        small = _make_transaction(
            rng,
            account_id,
            _amount(rng, MIN_AMOUNT, SMALL_AMOUNT),
            small_at,
            is_fraud=FRAUD_LABEL,
        )
        large = _make_transaction(
            rng,
            account_id,
            _amount(rng, LARGE_AMOUNT + 1, MAX_FRAUD_AMOUNT),
            small_at + timedelta(milliseconds=gap_ms),
            is_fraud=FRAUD_LABEL,
        )
        transactions.extend((small, large))

    while len(transactions) < batch_size:
        transactions.append(
            _make_transaction(
                rng,
                rng.choice(accounts),
                _amount(rng, MIN_NORMAL_AMOUNT, MAX_NORMAL_AMOUNT),
                now - timedelta(milliseconds=rng.randint(0, EVENT_JITTER_MS)),
            )
        )
    return transactions


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_timestamp(value: datetime) -> str:
    return _sql_literal(value.astimezone(timezone.utc).isoformat())


def accounts_sql(accounts: list[Account]) -> str:
    rows = ", ".join(
        f"({_sql_literal(account.account_id)}, {_sql_literal(account.name)}, "
        f"{_sql_literal(account.country)}, {_sql_timestamp(account.updated_at)})"
        for account in accounts
    )
    return (
        "INSERT INTO shop.accounts (account_id, name, country, updated_at) VALUES "
        f"{rows} ON CONFLICT (account_id) DO UPDATE SET "
        "name = EXCLUDED.name, country = EXCLUDED.country, "
        "updated_at = EXCLUDED.updated_at;\n"
    )


def transactions_sql(transactions: list[Transaction]) -> str:
    rows = ", ".join(
        f"({_sql_literal(transaction.transaction_id)}, "
        f"{_sql_literal(transaction.account_id)}, {transaction.amount:.2f}, "
        f"{_sql_literal(transaction.merchant)}, {_sql_literal(transaction.country)}, "
        f"{_sql_timestamp(transaction.created_at)})"
        for transaction in transactions
    )
    return (
        "INSERT INTO shop.transactions "
        "(transaction_id, account_id, amount, merchant, country, created_at) VALUES "
        f"{rows} ON CONFLICT (transaction_id) DO NOTHING;\n"
    )


def _psql_command(user: str, database: str) -> list[str]:
    command = ["docker", "compose"]
    if _ENV_FILE.is_file():
        command += ["--env-file", str(_ENV_FILE)]
    command += [
        "-f",
        str(_COMPOSE_FILE),
        "exec",
        "-T",
        _POSTGRES_SERVICE,
        "psql",
        "-U",
        user,
        "-d",
        database,
        "-v",
        "ON_ERROR_STOP=1",
        "-q",
    ]
    return command


def _run_psql(command: list[str], sql: str) -> str:
    """Chạy `command` (psql trong container) với `sql` trên stdin; trả stdout."""
    env = os.environ.copy()
    # Compose từ chối file có biến `:?` rỗng; psql không cần key này.
    if not env.get("NINEROUTER_API_KEY"):
        env["NINEROUTER_API_KEY"] = COMPOSE_PLACEHOLDER_KEY
    try:
        result = subprocess.run(
            command,
            input=sql,
            text=True,
            capture_output=True,
            cwd=str(_REPO_ROOT),
            env=env,
            check=False,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(
            "không tìm thấy `docker`; cần docker compose để truy cập Postgres"
        ) from exc
    if result.returncode != 0:
        raise RuntimeError(
            f"psql thất bại (exit {result.returncode}): {result.stderr.strip()}"
        )
    return result.stdout

def write_sql(sql: str, *, user: str, database: str) -> None:
    """Chạy `sql` trong một transaction psql trên container Postgres đang chạy."""
    _run_psql(_psql_command(user, database), f"BEGIN;\n{sql}COMMIT;\n")

_QUERY_SEPARATOR = "|"

def query_rows(sql: str, *, user: str, database: str) -> list[list[str]]:
    """Chạy một câu SELECT, trả mỗi dòng là danh sách cột dạng chuỗi (tách bằng `|`, nên cột không được chứa `|`)."""
    command = _psql_command(user, database) + ["-At", "-F", _QUERY_SEPARATOR]
    output = _run_psql(command, sql)
    return [line.split(_QUERY_SEPARATOR) for line in output.splitlines() if line]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Sinh dữ liệu nguồn shop.accounts / shop.transactions"
    )
    parser.add_argument(
        "--count",
        type=int,
        default=BATCH_SIZE,
        help=f"số giao dịch cần sinh; 0 = chạy mãi (mặc định {BATCH_SIZE})",
    )
    parser.add_argument(
        "--accounts",
        type=int,
        default=DEFAULT_ACCOUNTS,
        help=f"số account seed (mặc định {DEFAULT_ACCOUNTS})",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_RATE,
        help=f"giao dịch/giây giữa hai batch, 0 = không chờ (mặc định {DEFAULT_RATE})",
    )
    parser.add_argument(
        "--fraud-ratio",
        type=float,
        default=DEFAULT_FRAUD_RATIO,
        help=f"tỉ lệ account có cặp gian lận mỗi batch (mặc định {DEFAULT_FRAUD_RATIO})",
    )
    parser.add_argument("--seed", type=int, default=42, help="seed RNG (mặc định 42)")
    args = parser.parse_args(argv)

    if args.count < 0:
        parser.error("--count phải >= 0")
    if args.accounts < 1:
        parser.error("--accounts phải >= 1")
    if not 0.0 <= args.fraud_ratio <= 1.0:
        parser.error("--fraud-ratio phải trong [0, 1]")
    if args.count == 0 and args.rate <= 0:
        parser.error("--count 0 cần --rate > 0 để không vòng lặp không nghỉ")

    rng = random.Random(args.seed)
    now = datetime.now(timezone.utc)
    accounts = generate_accounts(rng, args.accounts, now)
    account_ids = [account.account_id for account in accounts]
    user = os.environ.get("POSTGRES_USER", "fraud")
    database = os.environ.get("POSTGRES_DB", "fraud")

    write_sql(accounts_sql(accounts), user=user, database=database)

    emitted = 0
    while args.count == 0 or emitted < args.count:
        batch = generate_batch(
            rng,
            datetime.now(timezone.utc),
            account_ids,
            fraud_ratio=args.fraud_ratio,
        )
        if args.count:
            batch = batch[: args.count - emitted]
        write_sql(transactions_sql(batch), user=user, database=database)
        emitted += len(batch)
        if args.rate > 0 and (args.count == 0 or emitted < args.count):
            time.sleep(len(batch) / args.rate)

    print(
        f"accounts={len(accounts)} transactions={emitted} seed={args.seed} "
        f"fraud_ratio={args.fraud_ratio}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
