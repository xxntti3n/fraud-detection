#!/usr/bin/env python3
"""Đo recall của pipeline trên nhãn của `scripts/generator.py` (brief Task 8).

Đọc CSV nhãn, truy vấn `lake.gold.rule_hits` qua Trino, in recall tổng và theo
pattern, rồi exit 0/1 theo `--min-recall`. Chạy tay:

    python scripts/e2e_check.py --labels labels.csv --trino http://localhost:8080

Iceberg + Trino chỉ có trong compose của Task 10; không có Trino thì lệnh này
báo lỗi rõ ràng chứ không đoán.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

HITS_TABLE = "lake.gold.rule_hits"


@dataclass(frozen=True)
class Recall:
    total: int
    matched: int
    missing: list[str]

    @property
    def value(self) -> float:
        # Không có nhãn thì không có gì để đo: 0.0 để check fail, không phải 1.0.
        return 0.0 if self.total == 0 else self.matched / self.total


def compute_recall(labeled: set[str], hit_ids: set[str]) -> Recall:
    missing = sorted(labeled - hit_ids)
    return Recall(total=len(labeled), matched=len(labeled) - len(missing), missing=missing)


def read_labels(path: Path) -> dict[str, str]:
    """event_id → pattern của các sự kiện fraud."""
    labels: dict[str, str] = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            if str(row.get("is_fraud", "")).strip().lower() not in {"true", "1"}:
                continue
            labels[row["event_id"]] = row["pattern"]
    return labels


def trino_rows(
    base_url: str,
    sql: str,
    user: str = "e2e_check",
    timeout: float = 60.0,
) -> list[list[str]]:
    """Chạy một câu qua Trino REST (/v1/statement, theo nextUri tới hết)."""
    url: str | None = base_url.rstrip("/") + "/v1/statement"
    body: bytes | None = sql.encode()
    rows: list[list[str]] = []
    while url:
        headers = {"X-Trino-User": user}
        if body is not None:
            headers["Content-Type"] = "text/plain"
        request = urllib.request.Request(
            url, data=body, headers=headers, method="POST" if body is not None else "GET"
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                payload = json.load(response)
        except urllib.error.URLError as exc:
            raise RuntimeError(f"không gọi được Trino ở {base_url}: {exc}") from exc
        if "error" in payload:
            raise RuntimeError(f"Trino: {payload['error'].get('message', payload['error'])}")
        if payload.get("data"):
            rows.extend(payload["data"])
        url = payload.get("nextUri")
        body = None
    return rows


def hit_event_ids(base_url: str) -> set[str]:
    rows = trino_rows(base_url, f"SELECT DISTINCT event_id FROM {HITS_TABLE}")
    return {str(row[0]) for row in rows}


def duplicate_hit_count(base_url: str) -> int:
    """Số khoá (rule, entity, event, window_end) bị ghi trùng — HOP chỉ được một hit mỗi cửa sổ."""
    rows = trino_rows(
        base_url,
        f"""
        SELECT count(*) FROM (
          SELECT 1 FROM {HITS_TABLE}
          GROUP BY rule_id, entity_id, event_id, window_end
          HAVING count(*) > 1
        )
        """,
    )
    return int(rows[0][0]) if rows else 0


def check(labels_path: Path, trino_url: str, min_recall: float) -> int:
    labels = read_labels(labels_path)
    if not labels:
        print(f"không có nhãn fraud trong {labels_path}", file=sys.stderr)
        return 1
    hits = hit_event_ids(trino_url)
    recall = compute_recall(set(labels), hits)
    duplicates = duplicate_hit_count(trino_url)

    print(
        f"recall={recall.value:.3f} ({recall.matched}/{recall.total}) "
        f"duplicate_hits={duplicates} hits={len(hits)}"
    )
    for pattern in sorted(set(labels.values())):
        names = {event_id for event_id, name in labels.items() if name == pattern}
        pattern_recall = compute_recall(names, hits)
        print(
            f"  {pattern}: {pattern_recall.value:.3f} "
            f"({pattern_recall.matched}/{pattern_recall.total})"
        )
    if recall.missing:
        print(f"  miss (5 đầu): {', '.join(recall.missing[:5])}")

    ok = recall.value >= min_recall and duplicates == 0
    if not ok:
        print(f"FAIL: cần recall >= {min_recall} và 0 hit trùng", file=sys.stderr)
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Đo recall E2E từ nhãn generator")
    parser.add_argument("--labels", default="labels.csv")
    parser.add_argument("--trino", default="http://localhost:8080")
    parser.add_argument("--min-recall", type=float, default=0.9)
    args = parser.parse_args(argv)
    return check(Path(args.labels), args.trino, args.min_recall)


if __name__ == "__main__":
    sys.exit(main())
