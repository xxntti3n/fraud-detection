-- Luật burst_count: >= BURST_MIN_COUNT giao dịch của một account trong cửa sổ HOP
-- (size BURST_WINDOW_SIZE_SECONDS, slide BURST_WINDOW_SLIDE_SECONDS). Tham số mặc định: jobs/sql/params.env.
-- Đầu vào: view `tx_dedup` (20_detect.sql). Cửa sổ HOP chồng nhau nên một đợt burst có thể nằm trong
-- hai cửa sổ liên tiếp và ra hai candidate (candidate_id khác nhau vì khác window_start); chấp nhận, ghi trong spike.
INSERT INTO fluss.fraud.candidates
SELECT
    MD5(CONCAT_WS('|', 'burst_count', w.account_id, CAST(w.window_start AS STRING))) AS candidate_id,
    'burst_count'                                                                   AS rule,
    w.account_id                                                                    AS account_id,
    COALESCE(a.name, '')                                                            AS account_name,
    JSON_OBJECT(
        'count'        VALUE w.tx_count,
        'window_start' VALUE CAST(w.window_start AS STRING),
        'window_end'   VALUE CAST(w.window_end AS STRING)
    )                                                                               AS evidence,
    w.proc_time                                                                     AS detected_at
FROM (
    SELECT account_id, window_start, window_end, COUNT(*) AS tx_count, PROCTIME() AS proc_time
    FROM TABLE(HOP(TABLE tx_dedup, DESCRIPTOR(created_at),
                   INTERVAL '${BURST_WINDOW_SLIDE_SECONDS}' SECOND,
                   INTERVAL '${BURST_WINDOW_SIZE_SECONDS}' SECOND))
    GROUP BY account_id, window_start, window_end
    HAVING COUNT(*) >= ${BURST_MIN_COUNT}
) AS w
LEFT JOIN fluss.fraud.accounts FOR SYSTEM_TIME AS OF w.proc_time AS a
    ON w.account_id = a.account_id;
