#!/usr/bin/env python3
"""Sinh sự kiện tổng hợp có nhãn cho kiểm thử end-to-end (brief Task 8).

Phân phối: giờ cao điểm 9–11h và 19–22h, entity lặp theo Zipf, 2% fraud chia
ba pattern `burst`, `amount_spike`, `new_device`. Cùng seed → cùng dữ liệu.

Hai sink:

- `webhook` (mặc định): POST từng sự kiện vào control API `/api/ingest/<source>`;
  Job A đọc `events_inbound_staging` bằng postgres-cdc.
- `mysql`: ghi file SQL `INSERT INTO <table> ...` cho một bảng nghiệp vụ mà
  source `mysql-cdc`/`postgres-cdc` đọc trực tiếp (kind `sql` của spec). Cột
  khớp payload Job A parse: event_id, entity_id, entity_type, event_type,
  amount, ts_event, received_at, device_id.

Nhãn luôn ghi ra CSV `--labels` (entity_id, event_id, is_fraud, pattern) để
`scripts/e2e_check.py` đo recall. Bảng `labels` trong DB chưa có: migration
không tạo bảng đó và E2E không cần truy vấn nó (Ruling Task 8).

Ruling Task 8: mọi ca fraud đều mang amount > ngưỡng của rule mẫu (20tr) và
`new_device` cũng vậy — v1 không có chiều device trong `events_normalized` và
cửa sổ Flink không diễn đạt được "lần đầu thấy thiết bị", nên nhãn
`new_device` chỉ đo được qua rule amount. Khi schema có `device_id` thì
siết lại pattern này.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
from bisect import bisect_right
from collections import deque
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import accumulate
from pathlib import Path

PATTERNS = {"burst", "amount_spike", "new_device"}
PATTERN_ORDER = ("burst", "amount_spike", "new_device")
PEAK_HOURS = (9, 10, 19, 20, 21)
HOUR_WEIGHTS = tuple(3 if hour in PEAK_HOURS else 1 for hour in range(24))
EVENTS_PER_ENTITY_DAY = 4
# Mốc thời gian cố định: dữ liệu tất định, không phụ thuộc đồng hồ máy chạy.
BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)
ENTITY_TYPE = "driver"
EVENT_TYPE = "payment"
CENT = Decimal("0.01")


@dataclass(frozen=True)
class Event:
    event_id: str
    entity_id: str
    entity_type: str
    event_type: str
    amount: Decimal
    ts_event: datetime
    received_at: datetime
    device_id: str


@dataclass(frozen=True)
class Label:
    entity_id: str
    event_id: str
    is_fraud: bool
    pattern: str


@dataclass
class Dataset:
    events: list[Event]
    labels: list[Label]


def _validate(days: int, entities: int, fraud_rate: float) -> None:
    if days < 1:
        raise ValueError("days phải >= 1")
    if entities < 1:
        raise ValueError("entities phải >= 1")
    if not 0.0 <= fraud_rate <= 1.0:
        raise ValueError("fraud-rate phải trong [0, 1]")


def _pick_entity(rng: random.Random, entity_ids: list[str], cum: list[float]) -> str:
    """Zipf s=1: entity đầu xuất hiện nhiều hơn entity cuối."""
    index = bisect_right(cum, rng.random() * cum[-1])
    return entity_ids[min(index, len(entity_ids) - 1)]


def _pick_burst_entity(
    rng: random.Random, entity_ids: list[str], cum: list[float], used: set[str]
) -> str:
    """Mỗi ca burst một entity riêng: nhãn gom theo entity phải là đúng một ca."""
    for _ in range(20):
        entity_id = _pick_entity(rng, entity_ids, cum)
        if entity_id not in used:
            used.add(entity_id)
            return entity_id
    for entity_id in entity_ids:
        if entity_id not in used:
            used.add(entity_id)
            return entity_id
    raise ValueError("hết entity cho ca burst; tăng --entities")


def _amount(rng: random.Random, low: int, high: int) -> Decimal:
    return (Decimal(rng.randrange(low, high)) + CENT).quantize(CENT)


def _normal_amount(rng: random.Random) -> Decimal:
    """Lognormal quanh ~1–3tr VND; hiếm khi vượt ngưỡng fraud."""
    return (Decimal(str(rng.lognormvariate(14.3, 0.7)))).quantize(CENT)


def iter_dataset(
    days: int,
    entities: int,
    fraud_rate: float,
    seed: int,
    anchor: datetime = BASE_TIME,
) -> Iterator[tuple[Event, str | None]]:
    """Sinh lần lượt (event, pattern) — pattern None là sự kiện bình thường.

    Sinh theo luồng để CLI không phải giữ toàn bộ 30 ngày trong RAM.
    """
    _validate(days, entities, fraud_rate)
    rng = random.Random(seed)
    entity_ids = [f"d{i}" for i in range(entities)]
    cum = list(accumulate(1.0 / (i + 1) for i in range(len(entity_ids))))
    counter = 0
    total_events = days * entities * EVENTS_PER_ENTITY_DAY
    fraud_cases = max(3, round(total_events * fraud_rate / 4))
    cases_done = 0
    burst_used: set[str] = set()

    def make_event(
        entity_id: str,
        amount: Decimal,
        ts_event: datetime,
        device_id: str,
    ) -> Event:
        nonlocal counter
        counter += 1
        return Event(
            event_id=f"e{seed:04d}-{counter:08d}",
            entity_id=entity_id,
            entity_type=ENTITY_TYPE,
            event_type=EVENT_TYPE,
            amount=amount,
            ts_event=ts_event,
            received_at=ts_event + timedelta(seconds=rng.uniform(0.0, 2.0)),
            device_id=device_id,
        )

    for day in range(days):
        day_start = anchor + timedelta(days=day)
        for _ in range(entities * EVENTS_PER_ENTITY_DAY):
            hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
            entity_id = _pick_entity(rng, entity_ids, cum)
            ts_event = day_start + timedelta(hours=hour, seconds=rng.randrange(3600))
            yield (
                make_event(entity_id, _normal_amount(rng), ts_event, f"dev-{entity_id}"),
                None,
            )

        target_cases = round(fraud_cases * (day + 1) / days)
        while cases_done < target_cases:
            pattern = PATTERN_ORDER[cases_done % len(PATTERN_ORDER)]
            if pattern == "burst":
                entity_id = _pick_burst_entity(rng, entity_ids, cum, burst_used)
            else:
                entity_id = _pick_entity(rng, entity_ids, cum)
            cases_done += 1
            start = day_start + timedelta(
                hours=rng.randint(8, 21), seconds=rng.randrange(3600)
            )
            if pattern == "burst":
                ts_event = start
                for _ in range(rng.randint(3, 5)):
                    event = make_event(
                        entity_id,
                        _amount(rng, 21_000_000, 60_000_000),
                        ts_event,
                        f"dev-{entity_id}",
                    )
                    yield event, pattern
                    ts_event += timedelta(seconds=rng.randint(20, 100))
            elif pattern == "amount_spike":
                yield (
                    make_event(
                        entity_id,
                        _amount(rng, 25_000_000, 120_000_000),
                        start,
                        f"dev-{entity_id}",
                    ),
                    pattern,
                )
            else:  # new_device
                yield (
                    make_event(
                        entity_id,
                        _amount(rng, 21_000_000, 40_000_000),
                        start,
                        f"dev-{entity_id}-new{cases_done:05d}",
                    ),
                    pattern,
                )


def generate(
    days: int,
    entities: int,
    fraud_rate: float,
    seed: int,
    anchor: datetime = BASE_TIME,
) -> Dataset:
    """Bản thu hết vào bộ nhớ, dùng cho test và dữ liệu nhỏ."""
    events: list[Event] = []
    labels: list[Label] = []
    for event, pattern in iter_dataset(days, entities, fraud_rate, seed, anchor):
        events.append(event)
        if pattern is not None:
            labels.append(
                Label(
                    entity_id=event.entity_id,
                    event_id=event.event_id,
                    is_fraud=True,
                    pattern=pattern,
                )
            )
    return Dataset(events=events, labels=labels)


def webhook_payload(event: Event) -> dict:
    """Payload đúng các khoá Job A parse (jobs/sql/10_job_a.sql)."""
    return {
        "event_id": event.event_id,
        "entity_id": event.entity_id,
        "entity_type": event.entity_type,
        "event_type": event.event_type,
        "amount": f"{event.amount:.2f}",
        "ts_event": int(event.ts_event.timestamp() * 1000),
        "device_id": event.device_id,
    }


def insert_statement(event: Event, table: str) -> str:
    def q(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    return (
        f"INSERT INTO {table} "
        "(event_id, entity_id, entity_type, event_type, amount, ts_event, "
        "received_at, device_id) VALUES "
        f"({q(event.event_id)}, {q(event.entity_id)}, {q(event.entity_type)}, "
        f"{q(event.event_type)}, {event.amount:.2f}, "
        f"TIMESTAMP {q(event.ts_event.strftime('%Y-%m-%d %H:%M:%S'))}, "
        f"TIMESTAMP {q(event.received_at.strftime('%Y-%m-%d %H:%M:%S'))}, "
        f"{q(event.device_id)});"
    )


def _post(url: str, token: str | None, payload: dict, attempts: int = 3) -> None:
    body = json.dumps(payload).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    last: Exception | None = None
    for attempt in range(attempts):
        request = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                if response.status >= 300:
                    raise urllib.error.HTTPError(
                        url, response.status, response.reason, None, None
                    )
                return
        except urllib.error.HTTPError as exc:
            if exc.code < 500:  # 4xx là lỗi của mình: dừng, không thử lại
                raise
            last = exc
        except OSError as exc:
            last = exc
        if attempt + 1 < attempts:
            time.sleep(0.2 * (attempt + 1))
    raise RuntimeError(f"POST {url} thất bại sau {attempts} lần: {last}")


def _emit_webhook(payloads: Iterator[dict], url: str, token: str | None, workers: int) -> int:
    sent = 0
    pending: deque = deque()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for payload in payloads:
            pending.append(pool.submit(_post, url, token, payload))
            if len(pending) >= workers * 4:
                pending.popleft().result()
                sent += 1
        while pending:
            pending.popleft().result()
            sent += 1
    return sent


def _emit_sql(lines: Iterator[str], out: Path | None) -> int:
    written = 0
    if out is None:
        stream = sys.stdout
        close = False
    else:
        out.parent.mkdir(parents=True, exist_ok=True)
        stream = out.open("w", encoding="utf-8")
        close = True
    try:
        for line in lines:
            stream.write(line + "\n")
            written += 1
    finally:
        if close:
            stream.close()
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sinh sự kiện có nhãn cho E2E")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--entities", type=int, default=5000)
    parser.add_argument("--fraud-rate", type=float, default=0.02)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sink", choices=("webhook", "mysql"), default="webhook")
    parser.add_argument("--source-name", default="webhook-demo")
    parser.add_argument(
        "--url",
        default=None,
        help="mặc định http://localhost:8000/api/ingest/<source-name>",
    )
    parser.add_argument(
        "--token", default=None, help="Bearer token; mặc định đọc FRAUD_API_TOKEN"
    )
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--table", default="events", help="bảng đích của sink mysql")
    parser.add_argument("--out", default="seed/events.sql", help="file SQL của sink mysql")
    parser.add_argument("--labels", default="labels.csv")
    args = parser.parse_args(argv)

    token = args.token or os.environ.get("FRAUD_API_TOKEN")
    url = args.url or f"http://localhost:8000/api/ingest/{args.source_name}"

    labels_path = Path(args.labels)
    labels_path.parent.mkdir(parents=True, exist_ok=True)
    pairs = iter_dataset(
        days=args.days,
        entities=args.entities,
        fraud_rate=args.fraud_rate,
        seed=args.seed,
    )
    per_pattern = dict.fromkeys(PATTERN_ORDER, 0)
    with labels_path.open("w", encoding="utf-8", newline="") as labels_file:
        writer = csv.writer(labels_file)
        writer.writerow(["entity_id", "event_id", "is_fraud", "pattern"])

        def teed() -> Iterator[Event]:
            for event, pattern in pairs:
                if pattern is not None:
                    writer.writerow([event.entity_id, event.event_id, True, pattern])
                    per_pattern[pattern] += 1
                yield event

        if args.sink == "webhook":
            emitted = _emit_webhook(
                (webhook_payload(event) for event in teed()), url, token, args.workers
            )
        else:
            out = None if args.out == "-" else Path(args.out)
            emitted = _emit_sql(
                (insert_statement(event, args.table) for event in teed()), out
            )

    total_labels = sum(per_pattern.values())
    print(
        f"sink={args.sink} events={emitted} labels={total_labels} "
        f"({', '.join(f'{k}={v}' for k, v in per_pattern.items())}) "
        f"labels_file={labels_path}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
