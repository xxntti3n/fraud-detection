"""Nhịp event/hit cho trang /traffic.

Cửa sổ neo vào dữ liệu mới nhất (`max(ts_event)`), không phải đồng hồ máy chủ:
generator tạo mốc cố định và môi trường demo có thể chạy sau đó nhiều ngày.
"""

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import Source
from ..traffic import FlinkClient, TrafficUnavailable, TrinoClient
from .deps import get_flink, get_session, get_trino, require_user

router = APIRouter(prefix="/api/traffic", tags=["traffic"])

EVENTS_SQL = """
WITH latest AS (SELECT max(ts_event) AS t FROM lake.silver.events)
SELECT source_id, date_trunc('minute', ts_event) AS minute, count(*) AS events
FROM lake.silver.events, latest
WHERE ts_event > latest.t - INTERVAL '{minutes}' MINUTE
GROUP BY 1, 2
ORDER BY 2
"""

HITS_SQL = """
WITH latest AS (SELECT max(hit_at) AS t FROM lake.gold.rule_hits)
SELECT date_trunc('minute', hit_at) AS minute, count(*) AS hits
FROM lake.gold.rule_hits, latest
WHERE hit_at > latest.t - INTERVAL '{minutes}' MINUTE
GROUP BY 1
ORDER BY 1
"""

@router.get("")
def get_traffic(
    minutes: int = 15,
    session: Session = Depends(get_session),
    trino: TrinoClient = Depends(get_trino),
    flink: FlinkClient = Depends(get_flink),
    _: dict = Depends(require_user),
) -> dict:
    if not 1 <= minutes <= 240:
        raise HTTPException(422, "minutes phải trong [1, 240]")
    try:
        event_rows = trino.query(EVENTS_SQL.format(minutes=minutes))
        hit_rows = trino.query(HITS_SQL.format(minutes=minutes))
    except TrafficUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc

    names = {str(source.id): source.name for source in session.scalars(select(Source)).all()}
    try:
        jobs = flink.overview()
        flink_error = None
    except TrafficUnavailable as exc:
        jobs, flink_error = [], str(exc)

    return {
        "minutes": minutes,
        "events_per_minute": [
            {
                "minute": row[1],
                "source": names.get(str(row[0]), str(row[0])),
                "events": int(row[2]),
            }
            for row in event_rows
        ],
        "hits_per_minute": [{"minute": row[0], "hits": int(row[1])} for row in hit_rows],
        "jobs": jobs,
        "flink_error": flink_error,
        "backlog": None,
    }
