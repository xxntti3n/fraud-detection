#!/usr/bin/env bash
# Wrapper của scripts/smoke.py: nạp deploy/.env, kiểm tiền điều kiện (thất bại nhanh, rõ lý do) rồi chạy smoke.
#   scripts/smoke.sh [--phase all|alerts|lake] [--run-id ID]      (đối số chuyển nguyên cho smoke.py)
# Cổng host lấy từ deploy/.env (FLINK_PORT, ...); mặc định trùng deploy/.env.example.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -f deploy/.env ]]; then
  set -a
  # shellcheck disable=SC1091
  . deploy/.env
  set +a
fi

FLINK_REST_URL="${FLINK_REST_URL:-http://localhost:18081}"
TRINO_URL="${TRINO_URL:-http://localhost:18080}"
# Ngưỡng cảnh báo RAM khả dụng của VM docker (MiB): dưới mức này smoke dễ làm một container bị OOM-kill.
SMOKE_MIN_FREE_MIB="${SMOKE_MIN_FREE_MIB:-300}"
PROBE_TIMEOUT_S=5

phase="all"
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  [[ "${args[i]}" == "--phase" ]] && phase="${args[i + 1]:-all}"
  [[ "${args[i]}" == --phase=* ]] && phase="${args[i]#--phase=}"
done

die() { echo "PREFLIGHT FAIL: $*" >&2; exit 2; }

# 1. Container cần thiết đang chạy (tên theo compose project `fraud`).
required=(postgres jobmanager taskmanager)
[[ "$phase" != "lake" ]] && required+=(litellm)
[[ "$phase" != "alerts" ]] && required+=(trino)
running="$(docker ps --filter "label=com.docker.compose.project=fraud" --format '{{.Label "com.docker.compose.service"}}')" \
  || die "docker không trả lời"
for svc in "${required[@]}"; do
  grep -qx "$svc" <<<"$running" || die "container '$svc' không chạy (docker compose -f deploy/docker-compose.yml up -d $svc); xem docs/ops/runbook.md"
done

# 2. Job Flink RUNNING. Ingest và AGENT không có pipeline.name nên nhận theo tên Flink tự đặt cho INSERT.
jobs_json="$(curl -fsS -m "$PROBE_TIMEOUT_S" "$FLINK_REST_URL/jobs/overview")" || die "Flink REST $FLINK_REST_URL không trả lời"
running_jobs="$(python3 -c '
import json, sys
for j in json.load(sys.stdin)["jobs"]:
    if j["state"] == "RUNNING":
        print(j["name"])
' <<<"$jobs_json")"
need_job() { # $1 nhãn, $2 mẫu tên (grep -F)
  grep -qF -- "$2" <<<"$running_jobs" || die "job $1 không RUNNING (tên chứa '$2'); nộp theo docs/ops/runbook.md"
}
need_job ingest "insert-into_fluss.fraud.accounts,fluss.fraud.transactions"
need_job detect "fraud-detect"
need_job sink "fraud-alerts"
need_job tiering "Fluss Lake Tiering Service"
[[ "$phase" != "lake" ]] && need_job agent "insert-into_fluss.fraud.verdicts"

# 3. Trino (chỉ nửa lake).
if [[ "$phase" != "alerts" ]]; then
  curl -fsS -m "$PROBE_TIMEOUT_S" "$TRINO_URL/v1/info" >/dev/null || die "Trino $TRINO_URL không trả lời"
fi

# 4. RAM khả dụng của VM: chỉ cảnh báo (số đo thật nằm ở runbook), không chặn.
if command -v colima >/dev/null 2>&1; then
  free_mib="$(colima ssh -- free -m 2>/dev/null | awk '/^Mem:/ {print $7}')" || free_mib=""
  if [[ "$free_mib" =~ ^[0-9]+$ ]] && [[ "$free_mib" -lt "$SMOKE_MIN_FREE_MIB" ]]; then
    echo "WARN: VM docker chỉ còn ${free_mib}MiB RAM khả dụng (< ${SMOKE_MIN_FREE_MIB}); container có thể bị OOM-kill giữa chừng" >&2
  fi
fi

exec python3 -m scripts.smoke "$@"
