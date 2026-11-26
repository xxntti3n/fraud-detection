-- Luật small_then_large: giao dịch nhỏ (< SMALL_AMOUNT_MAX) rồi giao dịch lớn (> LARGE_AMOUNT_MIN)
-- trên cùng account trong SMALL_THEN_LARGE_WITHIN_SECONDS. Tham số mặc định: jobs/sql/params.env.
-- Đầu vào: view `tx_dedup` (20_detect.sql). `X*?` (reluctant) cho phép giao dịch khác của account xen giữa;
-- khớp ngắn nhất nên mỗi cặp ra một lần. candidate_id gắn với giao dịch lớn (trigger).
INSERT INTO fluss.fraud.candidates
SELECT
    MD5(CONCAT_WS('|', 'small_then_large', m.account_id, m.large_transaction_id)) AS candidate_id,
    'small_then_large'                                                          AS rule,
    m.account_id                                                                AS account_id,
    COALESCE(a.name, '')                                                        AS account_name,
    JSON_OBJECT(
        'small_transaction_id' VALUE m.small_transaction_id,
        'small_amount'         VALUE m.small_amount,
        'large_transaction_id' VALUE m.large_transaction_id,
        'large_amount'         VALUE m.large_amount
    )                                                                           AS evidence,
    m.proc_time                                                                 AS detected_at
FROM (
    SELECT t.*, PROCTIME() AS proc_time
    FROM tx_dedup
    MATCH_RECOGNIZE (
        PARTITION BY account_id
        ORDER BY created_at
        MEASURES
            S.transaction_id AS small_transaction_id,
            S.amount         AS small_amount,
            L.transaction_id AS large_transaction_id,
            L.amount         AS large_amount
        ONE ROW PER MATCH
        AFTER MATCH SKIP PAST LAST ROW
        PATTERN (S X*? L) WITHIN INTERVAL '${SMALL_THEN_LARGE_WITHIN_SECONDS}' SECOND
        DEFINE
            S AS S.amount < ${SMALL_AMOUNT_MAX},
            L AS L.amount > ${LARGE_AMOUNT_MIN}
    ) AS t
) AS m
LEFT JOIN fluss.fraud.accounts FOR SYSTEM_TIME AS OF m.proc_time AS a
    ON m.account_id = a.account_id;
