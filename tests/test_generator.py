"""Test bộ sinh dữ liệu nguồn `shop` (Task 2).

Không chạm Postgres: chỉ kiểm hình dạng batch, nhãn gian lận và tính tất định.
"""

from __future__ import annotations

import random
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.generator import (  # noqa: E402
    EVENT_JITTER_MS,
    LARGE_AMOUNT,
    SMALL_AMOUNT,
    generate_batch,
)

ACCOUNTS = [f"acc-{index:02d}" for index in range(20)]
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_generate_batch_contains_labeled_fraud_pattern() -> None:
    transactions = generate_batch(random.Random(1), NOW, ACCOUNTS)

    assert len(transactions) == 200

    fraud = [transaction for transaction in transactions if transaction.is_fraud]
    pairs = [
        (small, large)
        for small in fraud
        if small.amount < SMALL_AMOUNT
        for large in fraud
        if large.account_id == small.account_id
        and large.amount > LARGE_AMOUNT
        and 0 <= (large.created_at - small.created_at).total_seconds() < 60
    ]
    assert pairs, "batch không có cặp giao dịch nhỏ → lớn nào được gắn nhãn gian lận"


def test_generate_batch_deterministic() -> None:
    first = generate_batch(random.Random(1), NOW, ACCOUNTS)
    second = generate_batch(random.Random(1), NOW, ACCOUNTS)

    assert first == second
    # transaction_id là PK của shop.transactions: trùng khoá sẽ nuốt dòng khi upsert.
    assert len({transaction.transaction_id for transaction in first}) == len(first)


def test_generate_batch_zero_fraud_ratio_has_no_fraud_rows() -> None:
    transactions = generate_batch(
        random.Random(1), NOW, ACCOUNTS, fraud_ratio=0.0
    )

    assert len(transactions) == 200
    assert not any(transaction.is_fraud for transaction in transactions)

def test_generate_batch_created_at_stays_within_watermark_delay() -> None:
    """created_at ≈ now trong EVENT_JITTER_MS (< watermark 5s) để stream sống không bị luật coi là trễ."""
    transactions = generate_batch(random.Random(1), NOW, ACCOUNTS)

    assert EVENT_JITTER_MS < 5000
    for transaction in transactions:
        age_ms = (NOW - transaction.created_at).total_seconds() * 1000
        assert 0 <= age_ms <= EVENT_JITTER_MS
