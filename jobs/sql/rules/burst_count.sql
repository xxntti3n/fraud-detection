-- Luật burst_count: giao dịch thứ BURST_MIN_COUNT của một account trong BURST_WINDOW_SIZE_SECONDS gần nhất.
-- Tham số mặc định: jobs/sql/params.env. Đầu vào: view `tx_dedup` (20_detect.sql).
-- Dùng OVER (RANGE trượt theo event time) thay cho HOP: cửa sổ HOP chồng nhau nên cùng một đợt burst nằm
-- trong hai cửa sổ và ra hai candidate. Ở đây mỗi giao dịch có đúng một giá trị đếm; chỉ giao dịch làm số đếm
-- chạm đúng BURST_MIN_COUNT mới là trigger, nên một đợt burst ra một candidate và id không phụ thuộc timezone.
-- candidate_id = MD5(rule, account_id, transaction_id của trigger).
-- Giới hạn: hai giao dịch cùng mili-giây là "peer" của RANGE nên cùng nhận một số đếm; nếu số đếm nhảy qua
-- BURST_MIN_COUNT đúng ở cặp đó thì bỏ sót, nếu chạm đúng thì ra hai candidate (hai trigger khác nhau).
INSERT INTO fluss.fraud.candidates
SELECT
    MD5(CONCAT_WS('|', 'burst_count', b.account_id, b.transaction_id)) AS candidate_id,
    'burst_count'                                                      AS rule,
    b.account_id                                                       AS account_id,
    COALESCE(a.name, '')                                               AS account_name,
    JSON_OBJECT(
        'count'                  VALUE b.tx_count,
        'trigger_transaction_id' VALUE b.transaction_id,
        'window_seconds'         VALUE ${BURST_WINDOW_SIZE_SECONDS}
    )                                                                  AS evidence,
    b.proc_time                                                        AS detected_at
FROM (
    SELECT c.account_id, c.transaction_id, c.tx_count, PROCTIME() AS proc_time
    FROM (
        SELECT account_id, transaction_id,
               COUNT(*) OVER (
                   PARTITION BY account_id ORDER BY created_at
                   RANGE BETWEEN INTERVAL '${BURST_WINDOW_SIZE_SECONDS}' SECOND PRECEDING AND CURRENT ROW
               ) AS tx_count
        FROM tx_dedup
    ) AS c
    WHERE c.tx_count = ${BURST_MIN_COUNT}
) AS b
LEFT JOIN fluss.fraud.accounts FOR SYSTEM_TIME AS OF b.proc_time AS a
    ON b.account_id = a.account_id;
