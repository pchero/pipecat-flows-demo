#!/bin/bash
# End-to-end SIP call test for hamsai_simple
# Tests: SIPp → Kamailio → Asterisk → Go → Python Pipecat pipeline
# NOTE: No set -e — we track pass/fail manually via check()

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

ARI_PASSWORD="${ARI_PASSWORD:-hamsai123}"
: "${GOOGLE_APPLICATION_CREDENTIALS:?Set GOOGLE_APPLICATION_CREDENTIALS to your service account JSON path}"
export GOOGLE_APPLICATION_CREDENTIALS ARI_PASSWORD

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[FAIL]${NC} $1"; }

GO_PID=""
PY_PID=""
SIPP_PID=""

cleanup() {
    log_info "Cleaning up..."
    [ -n "$SIPP_PID" ] && kill "$SIPP_PID" 2>/dev/null; wait "$SIPP_PID" 2>/dev/null
    [ -n "$GO_PID" ]   && kill "$GO_PID" 2>/dev/null;   wait "$GO_PID" 2>/dev/null
    [ -n "$PY_PID" ]   && kill "$PY_PID" 2>/dev/null;   wait "$PY_PID" 2>/dev/null
    true
}
trap cleanup EXIT

PASS=0
FAIL=0

check() {
    local desc="$1"
    local result="$2"
    if [ "$result" -eq 0 ]; then
        echo -e "  ${GREEN}✓${NC} $desc"
        PASS=$((PASS + 1))
    else
        echo -e "  ${RED}✗${NC} $desc"
        FAIL=$((FAIL + 1))
    fi
}

# Helper: grep that never triggers set -e
try_grep() {
    grep -q "$1" "$2" 2>/dev/null
    return $?
}

# ─── Detect Docker bridge gateway ───────────────────────────────
DOCKER_BRIDGE_IP=$(docker network inspect docker_hamsai -f '{{range .IPAM.Config}}{{.Gateway}}{{end}}' 2>/dev/null || echo "172.18.0.1")
log_info "Docker bridge IP: $DOCKER_BRIDGE_IP"

# ─── Step 1: Verify Docker services ────────────────────────────
log_info "Step 1: Checking Docker services..."

docker ps --format "{{.Names}}" | grep -q "docker-asterisk-1"; check "Asterisk container running" $?
docker ps --format "{{.Names}}" | grep -q "docker-kamailio-1"; check "Kamailio container running" $?
curl -sf -u "hamsai:$ARI_PASSWORD" http://localhost:8088/ari/asterisk/info > /dev/null 2>&1; check "Asterisk ARI responding" $?

# ─── Step 2: Start Go service ──────────────────────────────────
log_info "Step 2: Building and starting Go service..."
cd "$PROJECT_DIR/go-service"
if ! go build -o go-service . 2>&1; then
    log_error "Go build failed"
    exit 1
fi

# Clear old logs
> /tmp/hamsai_go_test.log
> /tmp/hamsai_py_test.log
> /tmp/hamsai_sipp_test.log

./go-service > /tmp/hamsai_go_test.log 2>&1 &
GO_PID=$!
sleep 2

curl -sf http://localhost:8080/health > /dev/null 2>&1; check "Go service healthy" $?
try_grep "Connected to ARI WebSocket" /tmp/hamsai_go_test.log; check "Go connected to ARI" $?

# ─── Step 3: Start Python service ──────────────────────────────
log_info "Step 3: Starting Python service..."
cd "$PROJECT_DIR/python-service"
source venv/bin/activate
python main.py > /tmp/hamsai_py_test.log 2>&1 &
PY_PID=$!
sleep 4

curl -sf http://localhost:8000/openapi.json > /dev/null 2>&1; check "Python service healthy" $?

# ─── Step 4: Verify ARI stasis app ─────────────────────────────
log_info "Step 4: Checking Stasis app registration..."

curl -sf -u "hamsai:$ARI_PASSWORD" http://localhost:8088/ari/applications/hamsai 2>/dev/null | grep -q '"name":"hamsai"'
check "Stasis app 'hamsai' registered" $?

# ─── Step 5: Send SIP call ─────────────────────────────────────
log_info "Step 5: Sending SIP call via SIPp (10s call)..."
cd "$PROJECT_DIR"

sipp -sf test/sipp_uac.xml 127.0.0.1:5060 \
    -i "$DOCKER_BRIDGE_IP" \
    -m 1 -l 1 -t un \
    -timeout 60 \
    -timeout_error \
    > /tmp/hamsai_sipp_test.log 2>&1 &
SIPP_PID=$!

# Wait for call to be established (up to 15s)
log_info "  Waiting for call establishment..."
for i in $(seq 1 30); do
    if try_grep "Audio bridge started" /tmp/hamsai_go_test.log; then
        break
    fi
    sleep 0.5
done

try_grep "Audio bridge started" /tmp/hamsai_go_test.log; check "Audio bridge started" $?

# ─── Step 6: Verify pipeline components ────────────────────────
log_info "Step 6: Verifying pipeline..."

try_grep "StasisStart" /tmp/hamsai_go_test.log;             check "StasisStart received" $?
try_grep "Answered channel" /tmp/hamsai_go_test.log;        check "Channel answered" $?
try_grep "Created ExternalMedia" /tmp/hamsai_go_test.log;   check "ExternalMedia created" $?
try_grep "Connected to Asterisk media WS" /tmp/hamsai_go_test.log; check "Asterisk media WS connected" $?
try_grep "Bridge.*ready" /tmp/hamsai_go_test.log;           check "Bridge ready with both channels" $?
try_grep "Python pipeline started" /tmp/hamsai_go_test.log; check "Python pipeline started" $?
try_grep "Pipecat input WS connected" /tmp/hamsai_go_test.log;  check "Pipecat input WS connected" $?
try_grep "Pipecat output WS connected" /tmp/hamsai_go_test.log; check "Pipecat output WS connected" $?

# Wait a bit for LLM/TTS to process (they happen asynchronously after bridge starts)
log_info "  Waiting for LLM/TTS processing..."
for i in $(seq 1 20); do
    if try_grep "Generating TTS" /tmp/hamsai_py_test.log; then
        break
    fi
    sleep 0.5
done

try_grep "Starting pipeline" /tmp/hamsai_py_test.log; check "Python pipeline initialized" $?
try_grep "Generating chat" /tmp/hamsai_py_test.log;   check "LLM generated response" $?
try_grep "Generating TTS" /tmp/hamsai_py_test.log;    check "TTS synthesized audio" $?

# ─── Step 7: Wait for SIPp to finish ──────────────────────────
log_info "Step 7: Waiting for SIPp to complete (call duration + BYE)..."
wait "$SIPP_PID" 2>/dev/null
SIPP_EXIT=$?
SIPP_PID=""  # Already waited

# SIPp exit code 0 = success
check "SIPp scenario completed" $SIPP_EXIT

# Also check log for successful call count
try_grep "Successful call" /tmp/hamsai_sipp_test.log; check "SIPp reports successful call" $?

# ─── Step 8: Verify cleanup ───────────────────────────────────
log_info "Step 8: Verifying cleanup..."
sleep 3

try_grep "cleaned up" /tmp/hamsai_go_test.log; check "Session cleaned up" $?

# Check no active channels remain
ACTIVE_CHANNELS=$(curl -sf -u "hamsai:$ARI_PASSWORD" http://localhost:8088/ari/channels 2>/dev/null | python3 -c "import json,sys; print(len(json.load(sys.stdin)))" 2>/dev/null || echo "-1")
[ "$ACTIVE_CHANNELS" = "0" ]; check "No orphaned channels (count=$ACTIVE_CHANNELS)" $?

# ─── Summary ──────────────────────────────────────────────────
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo -e "  Results: ${GREEN}$PASS passed${NC}, ${RED}$FAIL failed${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

if [ "$FAIL" -gt 0 ]; then
    echo ""
    log_error "Some tests failed. Logs:"
    echo "  Go:     /tmp/hamsai_go_test.log"
    echo "  Python: /tmp/hamsai_py_test.log"
    echo "  SIPp:   /tmp/hamsai_sipp_test.log"
    exit 1
fi

log_info "All tests passed!"
exit 0
