# Spike — Job DETECT: luật SQL -> `fluss.fraud.candidates` (Task 5)

Ngày chạy: 2026-11-27. Flink 2.2.1, Fluss 1.0.0, Flink CDC 3.7.0. Mọi câu SQL chạy qua SQL Gateway bằng
`scripts/run_sql.py`. Job: `jobs/sql/20_detect.sql` (+ `jobs/sql/rules/*.sql`), `pipeline.name = fraud-detect`.

## Kết luận

- Dedup keep-first theo `transaction_id`, `ORDER BY created_at ASC` (thuộc tính event time), **giữ luồng append-only**
  và `MATCH_RECOGNIZE` + cửa sổ HOP nhận được. Kiểm bằng `EXPLAIN` và bằng chạy thật.
- `candidates` là bảng **log** (không PK), `table.datalake.enabled=true`, freshness 30s. Không gặp vấn đề khi bật datalake trên bảng này.
- Hai luật + lookup join chạy trong **một** statement set, **một** `TableSourceScan` (S4: dùng chung nguồn, đã đo).
- Chạy lại DETECT không state **re-emit** candidate (đã đo); `candidate_id` tất định nên chặng sau upsert là lớp chặn thứ hai.

## Dedup: kiểm chứng

Thử trong spec §8.1 đề xuất `ORDER BY proc_time`. Mình dùng `created_at` (thuộc tính rowtime của bảng, đã khai WATERMARK) thay vì
`proc_time`, vì doc Flink cho phép dedup theo bất kỳ thuộc tính thời gian nào và rowtime không cần cột phụ.

```
CREATE TEMPORARY VIEW tx_dedup AS SELECT ... FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY created_at ASC) AS rn
  FROM fluss.fraud.transactions) WHERE rn = 1;
EXPLAIN CHANGELOG_MODE SELECT * FROM tx_dedup;
```

Plan thực (nguyên văn các dòng chính):

```
Rank(strategy=[AppendFastStrategy], rankType=[ROW_NUMBER], rankRange=[rankStart=1, rankEnd=1], partitionBy=[transaction_id], orderBy=[ROWTIME created_at ASC], ..., changelogMode=[I])
Deduplicate(keep=[FirstRow], key=[transaction_id], order=[ROWTIME], outputInsertOnly=[true])
```

`changelogMode=[I]` và `outputInsertOnly=[true]`: không phát retract. `MATCH_RECOGNIZE` đặt trên view này EXPLAIN được
(`Match(...)` trên `Deduplicate(keep=[FirstRow] ...)`), không có lỗi "doesn't support consuming update and delete changes". Không phải thử cách khác.

Bằng chứng chạy thật (job đang RUNNING, đọc `scan.startup.mode=earliest`, 277 dòng log, 265 `transaction_id` khác nhau do các lần replay của test):

- Test `test_no_duplicate_candidate_on_replay`: ghi lại (INSERT ... SELECT từ chính bảng Fluss) đúng các dòng của một cặp gian lận và của một nhóm
  `BURST_MIN_COUNT - 1` giao dịch. Kết quả: cặp ra đúng 1 candidate; nhóm không vượt ngưỡng burst (nếu đếm đôi thì sẽ vượt).
- Đối chứng không dedup (job `ctl-nodedup`, cùng hai luật, ghi bảng tạm rồi đã DROP): đọc 277 dòng, ghi 31 `small_then_large` + 16 `burst_count`,
  trong khi job có dedup ghi ít hơn trên cùng dữ liệu (30 + 11 ở cùng thời điểm đọc). Chênh lệch gồm cả candidate do bản sao tạo ra và
  khác biệt do thời điểm đọc hai bảng (job còn chạy trong lúc test sinh dữ liệu), nên **chỉ kết luận định tính**: không dedup thì có thêm candidate; con số chính xác không đo được sạch.

### State của dedup và TTL

Deduplicate giữ state theo `transaction_id`. `table.exec.state.ttl` (job-level, đặt trong `20_detect.sql` bằng `SET`) = `${DEDUP_STATE_TTL}`,
mặc định `1 h` trong `jobs/sql/params.env` (cùng giá trị mặc định của sql-gateway trong `deploy/docker-compose.yml`). Ý nghĩa: bản trùng đến **muộn hơn TTL** sau bản gốc không bị loại.
Rủi ro replay (ingest nộp lại) ghi lại **toàn bộ** lịch sử ngay lập tức, nên với DETECT đang chạy bản trùng đến sát bản gốc; với DETECT mới khởi động lại không state thì state rỗng và dedup chạy trên lần đọc lại từ đầu.
Kích thước state đo được: checkpoint hoàn tất của job DETECT (277 dòng, 265 id) `state_size = 75542` byte (tổng mọi operator, một checkpoint). Chưa đo ở quy mô lớn; ước lượng tuyến tính theo số `transaction_id` trong cửa sổ TTL: **unverified** ngoài mẫu này.

## Restart không state: re-emit (đã đo)

Cách đo: huỷ job DETECT (`PATCH /jobs/<id>?mode=cancel`), nộp lại `00_catalog.sql` + `20_detect.sql` (không savepoint). Job đọc lại log từ `earliest` (277 dòng, giống lần đầu).
`SELECT COUNT(*), COUNT(DISTINCT candidate_id) FROM fluss.fraud.candidates` (bounded, giá trị cuối của changelog):

| | n | distinct `candidate_id` |
|-|-|-|
| trước khi huỷ | 41 | 41 |
| sau khi nộp lại | 84 | 43 |

Tức DETECT khởi động lại **ghi lại toàn bộ candidate cũ** (cùng `candidate_id`, +43 dòng; 2 candidate mới do dữ liệu mới xuất hiện giữa hai lần đọc). Bảng `candidates` là log nên các dòng trùng nằm lại.
Giảm thiểu:

1. `candidate_id = MD5(CONCAT_WS('|', rule, account_id, <khoá trigger>))`: với `small_then_large` khoá trigger là `transaction_id` của giao dịch lớn (cùng trigger -> cùng id, bất kể replay hay restart);
   với `burst_count` là `transaction_id` của giao dịch làm số đếm chạm đúng `BURST_MIN_COUNT` (không có timestamp ép STRING nên id không phụ thuộc `table.local-time-zone`). Task 6/7 phải **upsert/dedupe theo `candidate_id`** đây là lớp chặn thứ hai (**yêu cầu của Task 6/7, chưa làm**).
2. Chạy lại từ savepoint/checkpoint thì không đọc lại từ đầu (checkpoint đã bật 10s). Chưa thử restore từ savepoint: **unverified**.

Quyết định: `candidates` giữ là **bảng log**, không PK (spec: Flink Agents `fromTable` cần đầu vào insert-only; ràng buộc trong brief).

## S4 (spec §8.4): nhiều luật trong một statement set có dùng chung nguồn không

**Có, một lần đọc nguồn.** Job graph (`GET /jobs/<id>/plan`) của statement set hai luật có 5 vertex, trong đó đúng **1** `TableSourceScan(fluss, fraud, transactions)`:

```
Source: transactions -> Calc            (1 source, fan-out HASH sang hai nhánh)
  -> Deduplicate -> Calc -> LocalWindowAggregate  -> GlobalWindowAggregate -> Calc -> LookupJoin -> Sink(fraud.candidates)   (burst_count)
  -> Deduplicate -> StreamRecordTimestampInserter -> Match -> Calc -> LookupJoin -> Sink(fraud.candidates)                      (small_then_large)
```

Lưu ý: dedup **không** được dùng chung giữa hai nhánh: có hai operator `Deduplicate` (mỗi nhánh một cái, state riêng, kẹp trước nhánh). Nguồn chung, dedup nhân đôi state. Không đổi thiết kế theo ghi nhận này.

## Tham số hoá ngưỡng

Mặc định ở **một chỗ**: `jobs/sql/params.env` (`SMALL_AMOUNT_MAX=1000`, `LARGE_AMOUNT_MIN=5000000`, `SMALL_THEN_LARGE_WITHIN_SECONDS=60`,
`BURST_MIN_COUNT=5`, `BURST_WINDOW_SIZE_SECONDS=60`, `DEDUP_STATE_TTL=1 h`). Hai số tiền khớp `SMALL_AMOUNT`/`LARGE_AMOUNT` của `scripts/generator.py`
(không import được từ SQL; nếu đổi một nơi phải đổi nơi kia, **không có kiểm tự động**). `scripts/run_sql.py` nạp thứ tự: `params.env` < `deploy/.env` < môi trường shell, thay `${VAR}` trong SQL;
thiếu biến thì dừng. Thêm `--@include <file>` (đường dẫn tương đối file hiện tại) để `20_detect.sql` gom các file trong `rules/` vào một statement set.

## WORKAROUND / lỗi gặp khi làm

- **Đọc bảng datalake mặc định cần credential S3 phía Flink.** Lần đầu nộp DETECT, source `transactions` (bảng có `table.datalake.enabled`) lỗi:
  `FlinkRuntimeException: Failed to generate hybrid lake fluss splits` ... `SdkClientException: Unable to load credentials from any of the providers in the chain ...`.
  Mặc định (`scan.startup.mode=full`) đọc lai snapshot Iceberg rồi tới log. Job Flink không có credential Iceberg/S3 (tiering có, qua tham số `--datalake.iceberg.*`).
  WORKAROUND(`/*+ OPTIONS('scan.startup.mode'='earliest') */` trên nguồn của `tx_dedup`: bỏ qua lake, chỉ đọc log Fluss; gỡ khi Flink có catalog/credential Iceberg để đọc hybrid). Hệ quả: DETECT chỉ thấy phần log còn trong Fluss,
  dữ liệu đã bị tiering rồi xoá khỏi log (hết retention) sẽ không được đọc lại. Retention log Fluss: **chưa kiểm** (mặc định không xoá trong các lần thử ngắn này).
- Gateway `UPDATE_AFTER`/`INSERT`: `rows()` của `scripts/run_sql.py` trả kind dạng chữ (`INSERT`, `UPDATE_AFTER`, `UPDATE_BEFORE`), không phải `+I`/`-U`; test lọc `INSERT`/`UPDATE_AFTER`.
- Slot: ingest (2 vertex source + 2 sink), tiering và DETECT (5 vertex, parallelism 1) cùng với truy vấn đọc bounded của test cần nhiều slot hơn 2. Đổi `taskmanager.numberOfTaskSlots` 2 -> 4 trong `deploy/docker-compose.yml`
  (bộ nhớ TM không đổi). Với 2-3 slot, job truy vấn của test rơi `NoResourceAvailableException: Could not acquire the minimum required resources`. Cần đo lại bộ nhớ khi chạy thêm AGENT (Task 6). (Cập nhật Task 8: TM nay 6 slot, xem `docs/ops/runbook.md`.)

## Bộ nhớ (6GiB Colima, đo lúc DETECT chạy cùng ingest + tiering)

TM ~923MiB/1.75G, gateway ~553MiB/1G, JM ~646MiB/1.25G; máy ảo `free` còn ~469MiB khả dụng. Còn rất ít chỗ; khi thêm AGENT (Task 6) cần cắt bớt hoặc đo lại.

## Đã kiểm bằng test (`tests/test_detect_e2e.py`, cần stack chạy + DETECT RUNNING)

- `test_labeled_fraud_becomes_candidate`: cặp gian lận gắn nhãn của `generate_batch` **nguyên bản, không sửa created_at** (seed theo thời gian, account tiền tố `t5-<epoch>-`) -> candidate `small_then_large`, trigger = giao dịch lớn, `account_name` điền từ lookup.
- `test_no_duplicate_candidate_on_replay`: INSERT lại chính các dòng trong Fluss log (phương pháp an toàn, không đụng Postgres PK) -> đúng 1 candidate, không đếm đôi.
- `test_unknown_account_still_emits`: account không có trong `accounts` -> candidate với `account_name = ''` (COALESCE).
- `test_burst_count_one_candidate_per_burst`: `BURST_MIN_COUNT + 3` giao dịch trong ~2s (đợt này nằm trong hai cửa sổ HOP 60s/30s chồng nhau) -> đúng 1 candidate, trigger là giao dịch thứ `BURST_MIN_COUNT`.
- `test_same_transaction_never_two_candidates_per_rule`: không có hai candidate cùng (rule, giao dịch trigger).

### Thiết kế `burst_count` và candidate_id (fix round 1)

Bản đầu dùng HOP + `window_start`: đợt burst rơi vào hai cửa sổ chồng nhau cho hai candidate khác id, và `CAST(window_start AS STRING)` phụ thuộc `table.local-time-zone` (đổi timezone gateway sẽ đổi mọi id khi nộp lại, phá upsert phía sau).
Nay dùng `COUNT(*) OVER (PARTITION BY account_id ORDER BY created_at RANGE BETWEEN INTERVAL '<size>' SECOND PRECEDING AND CURRENT ROW)` và chỉ giữ dòng có số đếm đúng `BURST_MIN_COUNT`:
mỗi giao dịch có đúng một số đếm nên một đợt burst ra một candidate, `candidate_id` = MD5(rule, account_id, transaction_id của trigger). HOP và `BURST_WINDOW_SLIDE_SECONDS` bị bỏ.
Giới hạn còn lại (suy luận từ ngữ nghĩa RANGE, chưa đo): hai giao dịch cùng một mili-giây của cùng account là peer nên nhận cùng số đếm; nếu số đếm nhảy qua `BURST_MIN_COUNT` đúng ở cặp đó thì bỏ sót, nếu chạm đúng thì ra hai candidate (hai trigger khác nhau). Đợt burst kéo dài (số đếm vượt rồi tụt dưới ngưỡng rồi lên lại) ra candidate mới mỗi lần chạm ngưỡng: đúng ý nghĩa "một đợt mới".
Giao dịch trễ (dưới watermark) bị bỏ như các luật event-time khác.

## Chưa kiểm / giới hạn

- Dữ liệu đến trễ hơn watermark (5s) bị cả hai luật bỏ qua (mặc định của event-time). Đã xử lý ở nguồn: generator (`EVENT_JITTER_MS=2000`) gán `created_at` trong [now - 2s, now] nên stream sống không bị coi là trễ; test e2e dùng đầu ra nguyên bản của nó. Dữ liệu cũ nạp lại (backfill) từ nguồn khác vẫn sẽ bị bỏ: chưa có chế độ backfill vì chưa có nhu cầu.
- Test e2e dọn dòng Postgres của nó ở cuối module (giao dịch + account tiền tố `t5-<epoch>-`) nhưng bảng log Fluss không xoá được dòng: mỗi lần chạy để lại ~40 dòng `transactions` và vài candidate dưới tiền tố `t5-` (tiering đẩy tiếp sang Iceberg). Chặng sau (Task 6) phải lọc bỏ tiền tố `t5-`.
- `small_then_large` dùng `PATTERN (S X*? L)` (reluctant, cho phép giao dịch khác xen giữa) còn Task 3 dùng `S L`. Mình chọn `X*?` vì bộ sinh dữ liệu chèn giao dịch thường của cùng account giữa cặp; **chưa đo** số khớp hai mẫu trên cùng dữ liệu, và chưa kiểm khẳng định rằng `S L` bỏ sót cặp bị chen (suy luận từ ngữ nghĩa mẫu, unverified).
- Restore từ savepoint, retention log Fluss, và đọc hybrid (lake + log) từ Flink: unverified.
- Exactly-once của sink candidates: chưa đo.
