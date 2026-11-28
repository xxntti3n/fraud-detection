"""Test phần logic thuần của scripts/smoke.py (không cần stack).

Chỉ kiểm thứ làm smoke sai nghĩa nếu hỏng: dữ liệu có nhãn đúng hình dạng (nếu account bình thường chạm luật
burst thì `normal-quiet` báo nhầm; nếu account gian lận không có cặp nhỏ -> lớn thì `fraud-alerts` đợi vô ích)
và vòng đợi trả đúng giá trị / dừng đúng hạn.
"""

from __future__ import annotations

import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts import generator  # noqa: E402
from scripts.smoke import build_scenario, errored_accounts, is_error_verdict, missing_accounts, poll  # noqa: E402

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
BURST_MIN_COUNT = 5

def test_scenario_labels_fraud_accounts_and_keeps_normal_accounts_below_burst() -> None:
    scenario = build_scenario("abcd1234", 3, 4, BURST_MIN_COUNT, NOW)

    by_account = Counter(t.account_id for t in scenario.transactions)
    for account in scenario.fraud_accounts:
        own = sorted((t for t in scenario.transactions if t.account_id == account), key=lambda t: t.created_at)
        assert [t.is_fraud for t in own] == [True, True]
        assert own[0].amount < generator.SMALL_AMOUNT and own[1].amount > generator.LARGE_AMOUNT
    for account in scenario.normal_accounts:
        assert by_account[account] < BURST_MIN_COUNT
    assert not [t for t in scenario.transactions if t.account_id in scenario.normal_accounts and t.is_fraud]
    assert all(t.account_id.startswith(scenario.prefix) for t in scenario.transactions)
    assert scenario.watermark_account not in by_account

def test_missing_accounts_reports_only_absent_ones() -> None:
    assert missing_accounts(["a", "b"], [["a", "alert", "0.9"]]) == ["b"]

def test_error_verdict_rows_fail_the_llm_leg_but_threshold_outcomes_do_not() -> None:
    # SINK maps decision=error (confidence 0) and NULL confidence to review; psql -At prints NULL as "".
    assert is_error_verdict("review", "0") and is_error_verdict("review", "")
    # Outcomes of the threshold (not the smoke's business): alert, dismiss, and a real review (fraud below threshold).
    assert not is_error_verdict("alert", "0.95")
    assert not is_error_verdict("dismiss", "0.85")
    assert not is_error_verdict("review", "0.6")

    rows = [["a", "review", "0"], ["b", "review", ""], ["c", "alert", "0.9"], ["d", "review", "0.6"]]
    assert errored_accounts(["a", "b", "c", "d", "e"], rows) == ["a", "b"]  # "e" has no row: missing, not errored
    # An account with one real verdict among error rows is not a broken LLM leg.
    assert errored_accounts(["a"], [["a", "review", "0"], ["a", "alert", "0.9"]]) == []

def test_poll_returns_value_and_stops_at_deadline() -> None:
    attempts = iter([None, None, "ok"])
    assert poll(lambda: next(attempts), timeout_s=5.0, interval_s=0.0) == "ok"

    calls = []
    assert poll(lambda: calls.append(1), timeout_s=0.0, interval_s=0.0) is None
    assert len(calls) == 1
