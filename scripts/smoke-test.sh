#!/usr/bin/env bash
# =============================================================================
#  smoke-test.sh  —  end-to-end verification for the task queue system
# =============================================================================
#  Runs against a locally running docker compose stack.
#  Usage: bash scripts/smoke-test.sh
# =============================================================================

set -euo pipefail

SCHEDULER_URL="${SCHEDULER_URL:-http://localhost:8080}"
API_KEY="${API_KEY:-dev-key-1}"
POLL_INTERVAL=2
HEALTH_TIMEOUT=60
JOB_TIMEOUT=30

PASS=0
FAIL=0

# ── Colours ───────────────────────────────────────────────────────────────────
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
RESET='\033[0m'

ok()   { echo -e "${GREEN}  ✓ $*${RESET}"; ((PASS++)); }
fail() { echo -e "${RED}  ✗ $*${RESET}"; ((FAIL++)); }
info() { echo -e "${CYAN}  → $*${RESET}"; }
warn() { echo -e "${YELLOW}  ! $*${RESET}"; }

# ── 1. Wait for scheduler-service to be healthy ───────────────────────────────

echo ""
echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
echo -e "${CYAN}  Task Queue Smoke Test${RESET}"
echo -e "${CYAN}  Target: ${SCHEDULER_URL}${RESET}"
echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
echo ""

echo "[1/5] Waiting for scheduler-service to be healthy..."
elapsed=0
until curl -sf "${SCHEDULER_URL}/actuator/health" > /dev/null 2>&1; do
  if (( elapsed >= HEALTH_TIMEOUT )); then
    fail "Scheduler not healthy after ${HEALTH_TIMEOUT}s — is docker compose running?"
    exit 1
  fi
  info "Not ready yet (${elapsed}s elapsed) — retrying in ${POLL_INTERVAL}s..."
  sleep "$POLL_INTERVAL"
  (( elapsed += POLL_INTERVAL ))
done
ok "Scheduler is healthy"

# ── 2. Submit 3 jobs ──────────────────────────────────────────────────────────

echo ""
echo "[2/5] Submitting jobs..."

submit_job() {
  local job_type="$1"
  local priority="$2"
  local payload="$3"
  local idem_key="smoke-$(date +%s%N)-${job_type}"

  local body
  body=$(printf '{"jobType":"%s","payload":%s,"priority":"%s","maxRetries":3,"idempotencyKey":"%s","correlationId":"smoke-test"}' \
    "$job_type" "$payload" "$priority" "$idem_key")

  local response
  response=$(curl -sf -X POST "${SCHEDULER_URL}/api/v1/jobs" \
    -H "Content-Type: application/json" \
    -H "X-API-Key: ${API_KEY}" \
    -d "$body" 2>&1) || { fail "POST /api/v1/jobs failed for ${job_type}"; echo "$response"; return 1; }

  local job_id
  job_id=$(echo "$response" | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)

  if [[ -z "$job_id" ]]; then
    fail "Could not extract job ID for ${job_type} — response: ${response}"
    return 1
  fi

  ok "Submitted ${job_type} (${priority}) → id=${job_id:0:8}..."
  echo "$job_id"
}

JOB1=$(submit_job "EMAIL_SEND"       "HIGH"   '{"to":"smoke@example.com","subject":"Smoke test"}')
JOB2=$(submit_job "REPORT_GENERATE"  "MEDIUM" '{"reportId":"smoke-001","format":"PDF"}')
JOB3=$(submit_job "DATA_SYNC"        "LOW"    '{"source":"smoke","target":"test"}')

# ── 3. Poll each job until terminal ───────────────────────────────────────────

echo ""
echo "[3/5] Polling job status until COMPLETED or DEAD (max ${JOB_TIMEOUT}s each)..."

poll_job() {
  local job_id="$1"
  local label="$2"
  local elapsed=0

  while (( elapsed < JOB_TIMEOUT )); do
    local response
    response=$(curl -sf "${SCHEDULER_URL}/api/v1/jobs/${job_id}" \
      -H "X-API-Key: ${API_KEY}" 2>&1) || { fail "GET /api/v1/jobs/${job_id} failed"; return 1; }

    local status
    status=$(echo "$response" | grep -o '"status":"[^"]*"' | head -1 | cut -d'"' -f4)

    info "${label} (${job_id:0:8}…): status=${status} (${elapsed}s)"

    case "$status" in
      COMPLETED)
        ok "${label} → COMPLETED"
        return 0
        ;;
      DEAD)
        warn "${label} → DEAD (check failureReason in dashboard)"
        ok "${label} → reached terminal state (DEAD)"
        return 0
        ;;
      QUEUED|IN_PROGRESS|FAILED)
        sleep "$POLL_INTERVAL"
        (( elapsed += POLL_INTERVAL ))
        ;;
      *)
        fail "${label} → unexpected status '${status}'"
        return 1
        ;;
    esac
  done

  fail "${label} → timed out after ${JOB_TIMEOUT}s (last status: ${status:-unknown})"
}

poll_job "$JOB1" "EMAIL_SEND"
poll_job "$JOB2" "REPORT_GENERATE"
poll_job "$JOB3" "DATA_SYNC"

# ── 4. Check job list endpoint ────────────────────────────────────────────────

echo ""
echo "[4/5] Verifying list endpoint..."

list_response=$(curl -sf "${SCHEDULER_URL}/api/v1/jobs?size=10" \
  -H "X-API-Key: ${API_KEY}" 2>&1) || { fail "GET /api/v1/jobs failed"; list_response=""; }

if [[ -n "$list_response" ]]; then
  total=$(echo "$list_response" | grep -o '"totalElements":[0-9]*' | cut -d: -f2)
  ok "Job list returned (totalElements=${total:-unknown})"
fi

# ── 5. Fetch DLQ ─────────────────────────────────────────────────────────────

echo ""
echo "[5/5] Fetching dead letter queue..."

dlq_response=$(curl -sf "${SCHEDULER_URL}/api/v1/jobs/dlq" \
  -H "X-API-Key: ${API_KEY}" 2>&1) || { fail "GET /api/v1/jobs/dlq failed"; dlq_response=""; }

if [[ -n "$dlq_response" ]]; then
  dlq_count=$(echo "$dlq_response" | grep -o '"totalElements":[0-9]*' | cut -d: -f2)
  ok "DLQ endpoint reachable (dead jobs: ${dlq_count:-0})"
fi

# ── Summary ───────────────────────────────────────────────────────────────────

echo ""
echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
echo -e "  Results: ${GREEN}${PASS} passed${RESET}  ${RED}${FAIL} failed${RESET}"
echo -e "${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
echo ""

if (( FAIL > 0 )); then
  echo -e "${RED}  SMOKE TEST FAILED — check docker compose logs for details${RESET}"
  echo ""
  exit 1
else
  echo -e "${GREEN}  ALL CHECKS PASSED${RESET}"
  echo ""
  echo "  Dashboard   → http://localhost:5173"
  echo "  Scheduler   → http://localhost:8080/actuator/health"
  echo "  Worker      → http://localhost:8081/actuator/health"
  echo ""
  exit 0
fi
