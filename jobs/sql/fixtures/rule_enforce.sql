CREATE TEMPORARY VIEW hits AS
SELECT MD5(CONCAT('r-1024|3|driver|sliding|10m', CAST(entity_id AS STRING), '|', CAST(window_start AS STRING))) AS hit_id,
       entity_id,
       MAX(event_id) AS event_id,
       window_start,
       window_end,
       COUNT(*) AS n,
       SUM(amount) AS total
FROM TABLE(HOP(TABLE events, DESCRIPTOR(ts_event), INTERVAL '1' MINUTE, INTERVAL '10' MINUTE))
WHERE event_type = 'payment' AND amount > 20000000
GROUP BY entity_id, window_start, window_end
HAVING COUNT(*) >= 3 AND SUM(amount) >= 50000000

INSERT INTO lake.gold.rule_hits
SELECT hit_id,
       'r-1024',
       3,
       entity_id,
       event_id,
       'high',
       'enforce',
       'agent',
       'count>=3, sum>=50000000',
       CONCAT('n=', CAST(n AS STRING), ';total=', CAST(total AS STRING)),
       window_end
FROM hits

INSERT INTO fluss.fraud.detect_candidates
SELECT hit_id,
       hit_id,
       'r-1024',
       3,
       '3 lần/phút',
       'driver',
       entity_id,
       event_id,
       'high',
       'agent',
       'count>=3, sum>=50000000',
       CONCAT('n=', CAST(n AS STRING), ';total=', CAST(total AS STRING)),
       window_start,
       window_end
FROM hits
