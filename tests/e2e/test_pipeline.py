"""E2E có nhãn: generator → webhook → Job A/B → Iceberg → Trino (spec: recall ≥ 0.9).

Phần chạy được không cần Docker là phép tính recall; phần integration cần
compose của Task 10 và tài khoản admin. Ngưỡng recall KHÔNG được hạ: recall
thấp thì sửa rule mẫu hoặc generator (brief Task 8).
"""

import os
import time
from pathlib import Path

import pytest

from scripts import e2e_check, generator

MIN_RECALL = 0.9
E2E_DAYS = 7
E2E_ENTITIES = 200
TRINO_URL = os.environ.get("TRINO_URL", "http://localhost:8080")


def test_recall_math_counts_missing_events():
    result = e2e_check.compute_recall({"e1", "e2", "e3"}, {"e1", "e2"})
    assert result.total == 3
    assert result.matched == 2
    assert result.value == pytest.approx(2 / 3)
    assert result.missing == ["e3"]


def _hit_count(trino_url: str) -> int:
    rows = e2e_check.trino_rows(trino_url, f"SELECT count(*) FROM {e2e_check.HITS_TABLE}")
    return int(rows[0][0]) if rows else 0


def _wait_for_stable_hits(trino_url: str, timeout: float = 600.0, step: float = 10.0) -> int:
    """Chờ tới khi số hit không đổi qua hai lần poll (Job B đã xử lý hết backlog)."""
    deadline = time.monotonic() + timeout
    previous = -1
    while time.monotonic() < deadline:
        current = _hit_count(trino_url)
        if current > 0 and current == previous:
            return current
        previous = current
        time.sleep(step)
    raise AssertionError(f"rule_hits không ổn định sau {timeout:.0f}s (count={previous})")


@pytest.mark.integration
def test_pipeline_detects_labeled_fraud(api, published_rules, tmp_path: Path):
    assert published_rules, "phải có rule đã publish"
    labels = tmp_path / "labels.csv"

    exit_code = generator.main(
        [
            "--days",
            str(E2E_DAYS),
            "--entities",
            str(E2E_ENTITIES),
            "--fraud-rate",
            "0.02",
            "--seed",
            "42",
            "--sink",
            "webhook",
            "--url",
            api.ingest_url(),
            "--token",
            api.token,
            "--labels",
            str(labels),
        ]
    )
    assert exit_code == 0

    _wait_for_stable_hits(TRINO_URL)
    assert e2e_check.check(labels, TRINO_URL, MIN_RECALL) == 0, "recall dưới ngưỡng"
