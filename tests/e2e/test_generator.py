"""Generator dữ liệu tổng hợp có nhãn (brief Task 8, spec §: "dữ liệu thật" ở v1).

Nhãn chỉ có nghĩa nếu nó trỏ đúng sự kiện và đúng pattern; ba test dưới khoá
điều đó: cùng seed → cùng dữ liệu, nhãn dùng đúng pattern đã khai, và ca
`burst` thật sự thoả tiêu chí của rule mẫu (>=3 giao dịch > 20tr trong 10').
"""

from datetime import timedelta
from decimal import Decimal

from scripts.generator import PATTERNS, generate

BURST_THRESHOLD = Decimal("20000000")
BURST_WINDOW = timedelta(minutes=10)


def test_deterministic_with_seed():
    a = generate(days=2, entities=30, fraud_rate=0.1, seed=42)
    b = generate(days=2, entities=30, fraud_rate=0.1, seed=42)
    c = generate(days=2, entities=30, fraud_rate=0.1, seed=43)
    assert a.events == b.events, "cùng seed phải ra cùng sự kiện"
    assert a.labels == b.labels, "cùng seed phải ra cùng nhãn"
    assert a.events != c.events, "seed khác phải ra dữ liệu khác"


def test_injected_fraud_has_known_pattern():
    data = generate(days=3, entities=100, fraud_rate=0.05, seed=7)
    assert data.labels, "phải có sự kiện fraud có nhãn"
    by_id = {event.event_id: event for event in data.events}
    for label in data.labels:
        assert label.is_fraud is True
        assert label.pattern in PATTERNS, label.pattern
        assert label.event_id in by_id, "nhãn phải trỏ tới sự kiện có thật"
        assert by_id[label.event_id].entity_id == label.entity_id
        # Ruling Task 8: mọi ca fraud đều trên ngưỡng amount của rule mẫu, để
        # recall của E2E đo được bằng rule có sẵn (không có chiều device ở v1).
        assert by_id[label.event_id].amount > BURST_THRESHOLD
    assert {label.pattern for label in data.labels} == PATTERNS, "đủ cả 3 pattern"


def test_burst_pattern_trips_its_rule():
    data = generate(days=3, entities=100, fraud_rate=0.05, seed=7)
    by_id = {event.event_id: event for event in data.events}
    bursts: dict[str, list] = {}
    for label in data.labels:
        if label.pattern == "burst":
            bursts.setdefault(label.entity_id, []).append(by_id[label.event_id])
    assert bursts, "phải có ít nhất một ca burst"
    for entity_id, group in bursts.items():
        assert len(group) >= 3, f"{entity_id}: burst phải có >= 3 giao dịch"
        assert all(event.amount > BURST_THRESHOLD for event in group)
        span = max(event.ts_event for event in group) - min(
            event.ts_event for event in group
        )
        assert span <= BURST_WINDOW, f"{entity_id}: burst phải nằm trong 10'"
