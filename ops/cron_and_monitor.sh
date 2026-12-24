#!/usr/bin/env bash
# =============================================================================
# cron_and_monitor.sh
# 크론 등록, 증분/낙찰 반영, 지오코딩 재시도, 실패·지연 알림 골격
#
# 환경 변수 (값은 환경에서만 읽고 스크립트에 하드코딩하지 않는다):
#   DATABASE_URL
#   NAVER_MAP_CLIENT_ID / NAVER_MAP_CLIENT_SECRET
#   ALERT_WEBHOOK_URL          실패·지연 알림 웹훅
#   AUCTION_HOME               저장소 루트 (기본: 스크립트 상위 디렉터리)
#   INGEST_INPUT_INCREMENTAL   증분 입력 파일
#   INGEST_INPUT_COURT         법원 공식 결과 입력 파일
#   INGEST_INPUT_SAME_DAY      당일 속보 입력 파일
#   PYTHON_BIN                 기본 python3
#
# 사용:
#   ./ops/cron_and_monitor.sh install-cron
#   ./ops/cron_and_monitor.sh run-incremental
#   ./ops/cron_and_monitor.sh run-court-official
#   ./ops/cron_and_monitor.sh run-same-day
#   ./ops/cron_and_monitor.sh run-geocode-retry
#   ./ops/cron_and_monitor.sh health-check
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AUCTION_HOME="${AUCTION_HOME:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
LOCK_DIR="${LOCK_DIR:-/tmp/naver-auction-map}"
LOG_DIR="${LOG_DIR:-${AUCTION_HOME}/logs}"
CRON_TZ_VALUE="${CRON_TZ_VALUE:-Asia/Seoul}"

# 지연 판정 (분). health-check 가 sync_runs 최근 성공 시각과 비교한다.
LAG_INCREMENTAL_MIN="${LAG_INCREMENTAL_MIN:-150}"     # 2시간 주기 + 여유
LAG_SAME_DAY_MIN="${LAG_SAME_DAY_MIN:-90}"
LAG_COURT_MIN="${LAG_COURT_MIN:-1560}"               # 평일 1회 + 여유 (~26h)
LAG_GEOCODE_MIN="${LAG_GEOCODE_MIN:-1560}"

mkdir -p "${LOCK_DIR}" "${LOG_DIR}"

usage() {
  cat <<'EOF'
Usage: cron_and_monitor.sh <command>

Commands:
  install-cron         KST 기준 crontab 항목 등록 (기존 동일 태그 교체)
  run-incremental      진행/예정 증분 수집 (2시간 주기)
  run-court-official   D+1 법원 공식 낙찰 결과 반영
  run-same-day         당일 오후 낙찰 속보 반영
  run-geocode-retry    지오코딩 실패 큐 재시도
  health-check         sync_runs 실패·지연 점검 후 웹훅 알림
EOF
}

log() {
  printf '%s %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "$*" | tee -a "${LOG_DIR}/cron_and_monitor.log"
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    log "ERROR: required command not found: $1"
    exit 1
  }
}

with_lock() {
  local name="$1"
  shift
  local lockfile="${LOCK_DIR}/${name}.lock"
  exec 9>"${lockfile}"
  if ! flock -n 9; then
    log "SKIP: ${name} already running (lock ${lockfile})"
    exit 0
  fi
  "$@"
}

alert() {
  local message="$1"
  log "ALERT: ${message}"
  if [[ -z "${ALERT_WEBHOOK_URL:-}" ]]; then
    log "ALERT_WEBHOOK_URL 미설정 — 로그만 남김"
    return 0
  fi
  # Slack/Discord 호환 text 필드. 운영 웹훅 포맷에 맞게 TODO 조정.
  local payload
  payload="$(printf '{"text":"%s"}' "$(printf '%s' "${message}" | sed 's/"/\\"/g')")"
  if command -v curl >/dev/null 2>&1; then
    curl -fsS -X POST -H 'Content-Type: application/json' \
      --data "${payload}" "${ALERT_WEBHOOK_URL}" >/dev/null \
      || log "WARN: webhook 전송 실패"
  else
    log "WARN: curl 없음 — webhook 생략"
  fi
}

run_ingest() {
  local stage="$1"
  local input_var="$2"
  local input_path="${!input_var:-}"
  if [[ -z "${input_path}" ]]; then
    log "ERROR: ${input_var} 환경 변수가 필요합니다"
    alert "[auction] ${stage} 실패: ${input_var} 미설정"
    exit 1
  fi
  if [[ ! -f "${input_path}" ]]; then
    log "ERROR: 입력 파일 없음: ${input_path}"
    alert "[auction] ${stage} 실패: 입력 파일 없음 ${input_path}"
    exit 1
  fi
  log "START ingest stage=${stage} input=${input_path}"
  if ! "${PYTHON_BIN}" "${AUCTION_HOME}/collector/ingest_incremental.py" \
      --input "${input_path}" \
      --source "${INGEST_SOURCE:-court}" \
      --stage "${stage}" \
      --job-name "ingest_${stage}"; then
    alert "[auction] ingest ${stage} 실패"
    exit 1
  fi
  log "DONE ingest stage=${stage}"
}

cmd_run_incremental() {
  with_lock "run-incremental" run_ingest "incremental" "INGEST_INPUT_INCREMENTAL"
}

cmd_run_court_official() {
  with_lock "run-court-official" run_ingest "court_official" "INGEST_INPUT_COURT"
}

cmd_run_same_day() {
  with_lock "run-same-day" run_ingest "same_day_vendor" "INGEST_INPUT_SAME_DAY"
}

cmd_run_geocode_retry() {
  with_lock "run-geocode-retry" _run_geocode_retry
}

_run_geocode_retry() {
  log "START geocode retry"
  if ! "${PYTHON_BIN}" "${AUCTION_HOME}/collector/geocode_worker.py" \
      --retry-failed \
      --batch-size "${GEOCODE_BATCH_SIZE:-100}" \
      --max-retries "${GEOCODE_MAX_RETRIES:-5}" \
      --rate-limit-qps "${GEOCODE_QPS:-5}" \
      --job-name "geocode_retry"; then
    alert "[auction] geocode retry 실패"
    exit 1
  fi
  log "DONE geocode retry"
}

# psql 로 sync_runs 를 조회한다. DATABASE_URL 필수.
psql_query() {
  local sql="$1"
  if [[ -z "${DATABASE_URL:-}" ]]; then
    log "ERROR: DATABASE_URL 미설정"
    return 1
  fi
  require_cmd psql
  psql "${DATABASE_URL}" -v ON_ERROR_STOP=1 -At -c "${sql}"
}

check_job_lag() {
  local job_name="$1"
  local lag_min="$2"
  local last_ok
  last_ok="$(psql_query "SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MAX(finished_at)))/60, 999999)::int FROM sync_runs WHERE job_name = '${job_name}' AND status = 'success';")"
  if [[ "${last_ok}" -ge "${lag_min}" ]]; then
    alert "[auction] ${job_name} 지연: 마지막 성공 ${last_ok}분 전 (임계 ${lag_min}분)"
    return 1
  fi
  log "OK lag ${job_name}: ${last_ok}분 전"
  return 0
}

cmd_health_check() {
  with_lock "health-check" _health_check
}

_health_check() {
  log "START health-check"
  local failed=0

  if [[ -z "${DATABASE_URL:-}" ]]; then
    alert "[auction] health-check 실패: DATABASE_URL 미설정"
    exit 1
  fi

  local recent_fail
  recent_fail="$(psql_query "SELECT COUNT(*) FROM sync_runs WHERE status = 'failed' AND started_at >= NOW() - INTERVAL '2 hours';")"
  if [[ "${recent_fail}" -gt 0 ]]; then
    local detail
    detail="$(psql_query "SELECT job_name || ':' || COALESCE(error_message, '') FROM sync_runs WHERE status = 'failed' AND started_at >= NOW() - INTERVAL '2 hours' ORDER BY started_at DESC LIMIT 5;")"
    alert "[auction] 최근 2시간 실패 ${recent_fail}건: ${detail}"
    failed=1
  else
    log "OK recent failures: 0"
  fi

  check_job_lag "ingest_incremental" "${LAG_INCREMENTAL_MIN}" || failed=1
  check_job_lag "ingest_same_day_vendor" "${LAG_SAME_DAY_MIN}" || true
  # 당일 속보·법원 공식은 평일 스케줄이므로 주말에는 지연 알림을 완화한다.
  local dow
  dow="$(TZ="${CRON_TZ_VALUE}" date '+%u')"  # 1=월 … 7=일
  if [[ "${dow}" -le 5 ]]; then
    check_job_lag "ingest_court_official" "${LAG_COURT_MIN}" || failed=1
  fi
  check_job_lag "geocode_retry" "${LAG_GEOCODE_MIN}" || failed=1

  if [[ "${failed}" -ne 0 ]]; then
    log "DONE health-check with issues"
    exit 1
  fi
  log "DONE health-check ok"
}

cmd_install_cron() {
  require_cmd crontab
  local runner="${AUCTION_HOME}/ops/cron_and_monitor.sh"
  local tag="# naver-auction-map-realtime"
  local tmp
  tmp="$(mktemp)"

  # 기존 crontab 에서 이 프로젝트 블록만 제거한 뒤 다시 붙인다.
  crontab -l 2>/dev/null | grep -v 'naver-auction-map-realtime' | grep -v "${runner}" >"${tmp}" || true

  cat >>"${tmp}" <<EOF
${tag}
CRON_TZ=${CRON_TZ_VALUE}
# 진행/예정 증분: 07:30–21:30, 2시간 간격
30 7-21/2 * * * ${runner} run-incremental ${tag}
# D+1 법원 공식 낙찰 반영: 평일 07:15, 08:30
15 7 * * 1-5 ${runner} run-court-official ${tag}
30 8 * * 1-5 ${runner} run-court-official ${tag}
# 당일 오후 낙찰 속보: 평일 13:30–18:30 매시
30 13-18 * * 1-5 ${runner} run-same-day ${tag}
# 지오코딩 실패 큐: 매일 03:00
0 3 * * * ${runner} run-geocode-retry ${tag}
# 실패·지연 점검: 30분마다
*/30 * * * * ${runner} health-check ${tag}
EOF

  crontab "${tmp}"
  rm -f "${tmp}"
  log "crontab installed (TZ=${CRON_TZ_VALUE})"
  crontab -l | grep -A 20 'naver-auction-map-realtime' || true
}

main() {
  local cmd="${1:-}"
  case "${cmd}" in
    install-cron)       cmd_install_cron ;;
    run-incremental)    cmd_run_incremental ;;
    run-court-official) cmd_run_court_official ;;
    run-same-day)       cmd_run_same_day ;;
    run-geocode-retry)  cmd_run_geocode_retry ;;
    health-check)       cmd_health_check ;;
    -h|--help|help|"")  usage; exit 0 ;;
    *)
      usage
      exit 1
      ;;
  esac
}

main "$@"
