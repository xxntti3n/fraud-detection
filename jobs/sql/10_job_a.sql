-- Job A — ingest. Chạy: 00_catalog.sql → 01_sources.sql → file này trên cùng session gateway.
-- Khối giữa hai marker "logic" là thứ jobs/sql-tests/JobASqlTest chạy lại với dữ liệu bounded;
-- giữ khối này KHÔNG phụ thuộc catalog nào.

-- >>> logic begin
CREATE TEMPORARY VIEW parsed AS
SELECT id,
       source_id,
       event_id,
       JSON_VALUE(payload, '$.entity_id')   AS entity_id,
       JSON_VALUE(payload, '$.entity_type') AS entity_type,
       JSON_VALUE(payload, '$.event_type')  AS event_type,
       TRY_CAST(JSON_VALUE(payload, '$.amount') AS DECIMAL(18, 2)) AS amount,
       COALESCE(
         TO_TIMESTAMP_LTZ(TRY_CAST(JSON_VALUE(payload, '$.ts_event') AS BIGINT), 3),
         received_at
       ) AS ts_event,
       payload,
       received_at
FROM inbound;

CREATE TEMPORARY VIEW valid_events AS
SELECT id, source_id, event_id, entity_id, entity_type, event_type, amount, ts_event, received_at
FROM parsed
WHERE event_id IS NOT NULL AND entity_id IS NOT NULL AND event_type IS NOT NULL;

CREATE TEMPORARY VIEW rejected_events AS
SELECT id,
       event_id,
       CASE
         WHEN event_id IS NULL THEN 'missing event_id'
         WHEN entity_id IS NULL THEN 'missing entity_id'
         ELSE 'missing event_type'
       END AS reason,
       payload,
       received_at
FROM parsed
WHERE event_id IS NULL OR entity_id IS NULL OR event_type IS NULL;
-- <<< logic end

EXECUTE STATEMENT SET BEGIN

INSERT INTO fluss.fraud.events_normalized
SELECT event_id, source_id, entity_id, entity_type, event_type, amount, ts_event, received_at
FROM valid_events;

INSERT INTO lake.bronze.events
SELECT event_id, source_id, entity_id, entity_type, event_type, amount, ts_event, received_at,
       CURRENT_TIMESTAMP
FROM valid_events;

INSERT INTO lake.silver.events
SELECT event_id, entity_type, source_id, entity_id, event_type, amount, ts_event, received_at
FROM valid_events;

INSERT INTO fluss.fraud.ops_dead_letter
SELECT id, event_id, reason, payload, received_at
FROM rejected_events;

END;
