#!/usr/bin/env bash

set -Eeuo pipefail

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

if [[ -n "${PYTHON_BIN:-}" ]]; then
    PYTHON_BIN="$PYTHON_BIN"
elif [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
    PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
else
    PYTHON_BIN="python3"
fi
BASE_A="${BASE_A:-http://127.0.0.1:5001}"
BASE_B="${BASE_B:-http://127.0.0.1:5002}"
PORT_A="${PORT_A:-5001}"
PORT_B="${PORT_B:-5002}"
STARTUP_TIMEOUT_SECONDS="${STARTUP_TIMEOUT_SECONDS:-20}"
HEARTBEAT_INTERVAL_SECONDS="${HEARTBEAT_INTERVAL_SECONDS:-10}"
HEARTBEAT_CYCLES="${HEARTBEAT_CYCLES:-3}"
OFFLINE_TIMEOUT_SECONDS="${OFFLINE_TIMEOUT_SECONDS:-30}"
CLEANUP_INTERVAL_SECONDS="${CLEANUP_INTERVAL_SECONDS:-10}"
OFFLINE_GRACE_SECONDS="${OFFLINE_GRACE_SECONDS:-15}"
KEEP_LOGS="${KEEP_LOGS:-0}"

TMP_DIR="$(mktemp -d -t real-time-chat-demo.XXXXXX)"
SERVER_A_PID=""
SERVER_B_PID=""
SSE_A_PID=""
SSE_B_PID=""

log() {
    printf '[demo] %s\n' "$*"
}

fail() {
    printf '[demo][ERROR] %s\n' "$*" >&2
    if [[ -f "$TMP_DIR/server-a.log" ]]; then
        printf '\n--- Flask A log ---\n' >&2
        cat "$TMP_DIR/server-a.log" >&2
    fi
    if [[ -f "$TMP_DIR/server-b.log" ]]; then
        printf '\n--- Flask B log ---\n' >&2
        cat "$TMP_DIR/server-b.log" >&2
    fi
    if [[ -f "$TMP_DIR/sse-a.err" ]]; then
        printf '\n--- SSE A stderr ---\n' >&2
        cat "$TMP_DIR/sse-a.err" >&2
    fi
    if [[ -f "$TMP_DIR/sse-b.err" ]]; then
        printf '\n--- SSE B stderr ---\n' >&2
        cat "$TMP_DIR/sse-b.err" >&2
    fi
    exit 1
}

cleanup() {
    local pid
    set +e

    for pid in "$SSE_A_PID" "$SSE_B_PID"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null
            wait "$pid" 2>/dev/null
        fi
    done

    # Stop only Flask processes launched by this script. Existing instances
    # listening on ports 5001/5002 are reused and are never terminated here.
    for pid in "$SERVER_A_PID" "$SERVER_B_PID"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill -TERM "$pid" 2>/dev/null
            for _ in {1..30}; do
                kill -0 "$pid" 2>/dev/null || break
                sleep 0.1
            done
            if kill -0 "$pid" 2>/dev/null; then
                kill -KILL "$pid" 2>/dev/null
            fi
            wait "$pid" 2>/dev/null
        fi
    done

    if [[ "$KEEP_LOGS" == "1" ]]; then
        printf '[demo] Logs preserved at: %s\n' "$TMP_DIR"
    else
        rm -rf "$TMP_DIR"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for command in curl "$PYTHON_BIN"; do
    command -v "$command" >/dev/null 2>&1 || fail "Required command not found: $command"
done

if [[ ! -f "$ROOT_DIR/run.py" ]]; then
    fail "Run this script from the project checkout; run.py was not found."
fi

http_status() {
    local url="$1"
    curl --silent --show-error --max-time 2 \
        --output /dev/null --write-out '%{http_code}' "$url" 2>/dev/null || true
}

wait_for_server() {
    local base_url="$1"
    local port="$2"
    local pid="$3"
    local log_file="$4"
    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
    local status

    while (( SECONDS < deadline )); do
        status="$(http_status "$base_url/rooms")"
        if [[ "$status" == "200" ]]; then
            log "Flask instance ready at $base_url"
            return 0
        fi

        if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
            cat "$log_file" >&2 || true
            fail "Flask process for port $port exited during startup."
        fi
        sleep 0.25
    done

    cat "$log_file" >&2 || true
    fail "Flask instance at $base_url did not become ready within ${STARTUP_TIMEOUT_SECONDS}s."
}

ensure_instance() {
    local base_url="$1"
    local port="$2"
    local pid_variable="$3"
    local log_file="$4"
    local status
    local launched_pid=""

    status="$(http_status "$base_url/rooms")"

    if [[ "$status" == "200" ]]; then
        log "Reusing existing Flask instance at $base_url"
        return 0
    fi

    if [[ "$status" != "000" ]]; then
        fail "$base_url is reachable but GET /rooms returned HTTP $status; refusing to start another process on port $port."
    fi

    log "Starting Flask instance on port $port"
    PYTHONUNBUFFERED=1 "$PYTHON_BIN" run.py "$port" >"$log_file" 2>&1 &
    launched_pid=$!
    printf -v "$pid_variable" '%s' "$launched_pid"

    wait_for_server "$base_url" "$port" "$launched_pid" "$log_file"
}

request_json() {
    local method="$1"
    local url="$2"
    local payload="$3"
    local output_file="$4"

    curl --silent --show-error \
        --request "$method" \
        --header 'Content-Type: application/json' \
        --data "$payload" \
        --output "$output_file" \
        --write-out '%{http_code}' \
        "$url"
}

wait_for_sse_ready() {
    local name="$1"
    local pid="$2"
    local headers_file="$3"
    local base_url="$4"
    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))

    while (( SECONDS < deadline )); do
        if grep -Eqi '^HTTP/[0-9.]+ 200([[:space:]]|$)' "$headers_file" 2>/dev/null \
            && grep -Eqi '^Content-Type:[[:space:]]*text/event-stream' "$headers_file" 2>/dev/null; then
            log "SSE client $name connected to $base_url"
            return 0
        fi

        if ! kill -0 "$pid" 2>/dev/null; then
            fail "SSE client $name exited before receiving HTTP 200."
        fi
        sleep 0.1
    done

    fail "SSE client $name did not establish a stream at $base_url."
}

start_sse() {
    local name="$1"
    local base_url="$2"
    local events_file="$TMP_DIR/sse-${name}.events"
    local headers_file="$TMP_DIR/sse-${name}.headers"
    local errors_file="$TMP_DIR/sse-${name}.err"

    : >"$events_file"
    : >"$headers_file"
    : >"$errors_file"

    curl --silent --show-error --no-buffer --fail \
        --connect-timeout 3 \
        --header 'Accept: text/event-stream' \
        --dump-header "$headers_file" \
        "$base_url/rooms/$ROOM_ID/events" \
        >"$events_file" 2>"$errors_file" &

    local pid=$!
    if [[ "$name" == "a" ]]; then
        SSE_A_PID="$pid"
    else
        SSE_B_PID="$pid"
    fi

    wait_for_sse_ready "$name" "$pid" "$headers_file" "$base_url"
}

wait_for_pattern() {
    local file="$1"
    local pattern="$2"
    local timeout_seconds="$3"
    local description="$4"
    local deadline=$((SECONDS + timeout_seconds))

    while (( SECONDS < deadline )); do
        if grep --fixed-strings --quiet -- "$pattern" "$file" 2>/dev/null; then
            log "Confirmed: $description"
            return 0
        fi
        sleep 0.2
    done

    printf '\n--- SSE capture while waiting for %s ---\n' "$description" >&2
    cat "$file" >&2 || true
    fail "Timed out waiting for $description."
}

json_field() {
    local field="$1"
    local file="$2"
    "$PYTHON_BIN" -c \
        'import json,sys; value=json.load(open(sys.argv[2]))[sys.argv[1]]; print(json.dumps(value) if isinstance(value,(dict,list)) else value)' \
        "$field" "$file"
}

# -----------------------------------------------------------------------------
# Start/reuse the two required Flask instances.
# -----------------------------------------------------------------------------
ensure_instance "$BASE_A" "$PORT_A" SERVER_A_PID "$TMP_DIR/server-a.log"
ensure_instance "$BASE_B" "$PORT_B" SERVER_B_PID "$TMP_DIR/server-b.log"

# -----------------------------------------------------------------------------
# 1. Create a room.
# -----------------------------------------------------------------------------
ROOM_NAME="demo-$(date +%Y%m%d-%H%M%S)-$$"
ROOM_PAYLOAD="$("$PYTHON_BIN" -c 'import json,sys; print(json.dumps({"name":sys.argv[1]}))' "$ROOM_NAME")"
ROOM_STATUS="$(request_json POST "$BASE_A/rooms" "$ROOM_PAYLOAD" "$TMP_DIR/room.json")"
[[ "$ROOM_STATUS" == "201" ]] || fail "Room creation returned HTTP $ROOM_STATUS: $(cat "$TMP_DIR/room.json")"
ROOM_ID="$(json_field room "$TMP_DIR/room.json" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["id"])')"
log "Created room $ROOM_ID ($ROOM_NAME)"

# -----------------------------------------------------------------------------
# 2. Open two SSE clients simultaneously, one on each Flask instance.
# -----------------------------------------------------------------------------
start_sse a "$BASE_A"
start_sse b "$BASE_B"

# -----------------------------------------------------------------------------
# 3. Send one message through A and verify delivery through both SSE streams.
# -----------------------------------------------------------------------------
MESSAGE_AUTHOR="demo-user"
MESSAGE_CONTENT="demo-message-$ROOM_ID-$$"
MESSAGE_PAYLOAD="$("$PYTHON_BIN" -c 'import json,sys; print(json.dumps({"author":sys.argv[1],"content":sys.argv[2]}))' "$MESSAGE_AUTHOR" "$MESSAGE_CONTENT")"
IDEMPOTENCY_KEY="demo-message-$ROOM_ID-$$"

MESSAGE_STATUS="$(curl --silent --show-error \
    --request POST "$BASE_A/rooms/$ROOM_ID/messages" \
    --header 'Content-Type: application/json' \
    --header "Idempotency-Key: $IDEMPOTENCY_KEY" \
    --data "$MESSAGE_PAYLOAD" \
    --output "$TMP_DIR/message.json" \
    --write-out '%{http_code}')"
[[ "$MESSAGE_STATUS" == "201" ]] || fail "Message creation returned HTTP $MESSAGE_STATUS: $(cat "$TMP_DIR/message.json")"
MESSAGE_SEQ="$(json_field message "$TMP_DIR/message.json" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin)["seq"])')"
log "Created message sequence $MESSAGE_SEQ through Flask A"

wait_for_pattern "$TMP_DIR/sse-b.events" "event: message" 10 "message event on SSE B"
wait_for_pattern "$TMP_DIR/sse-b.events" "$MESSAGE_CONTENT" 10 "message payload on SSE B"
wait_for_pattern "$TMP_DIR/sse-a.events" "$MESSAGE_CONTENT" 10 "message payload on SSE A"

# -----------------------------------------------------------------------------
# 4. Delete the message and confirm the delete event on both streams.
# -----------------------------------------------------------------------------
DELETE_PAYLOAD="$("$PYTHON_BIN" -c 'import json,sys; print(json.dumps({"author":sys.argv[1]}))' "$MESSAGE_AUTHOR")"
DELETE_STATUS="$(request_json DELETE "$BASE_A/rooms/$ROOM_ID/messages/$MESSAGE_SEQ" "$DELETE_PAYLOAD" "$TMP_DIR/delete.json")"
[[ "$DELETE_STATUS" == "200" ]] || fail "Message deletion returned HTTP $DELETE_STATUS: $(cat "$TMP_DIR/delete.json")"

wait_for_pattern "$TMP_DIR/sse-b.events" "event: delete" 10 "delete event on SSE B"
wait_for_pattern "$TMP_DIR/sse-b.events" "\"message_seq\":$MESSAGE_SEQ" 10 "deleted message sequence on SSE B"
wait_for_pattern "$TMP_DIR/sse-a.events" "\"message_seq\":$MESSAGE_SEQ" 10 "deleted message sequence on SSE A"
log "Message $MESSAGE_SEQ deletion was delivered through SSE"

# -----------------------------------------------------------------------------
# 5. Send heartbeats at the specified 10-second interval.
# -----------------------------------------------------------------------------
USER_ID="demo-presence-$ROOM_ID-$$"
HEARTBEAT_PAYLOAD="$("$PYTHON_BIN" -c 'import json,sys; print(json.dumps({"user_id":sys.argv[1]}))' "$USER_ID")"

for ((cycle = 1; cycle <= HEARTBEAT_CYCLES; cycle++)); do
    HEARTBEAT_STATUS="$(request_json POST "$BASE_A/rooms/$ROOM_ID/heartbeat" "$HEARTBEAT_PAYLOAD" "$TMP_DIR/heartbeat-$cycle.json")"
    [[ "$HEARTBEAT_STATUS" == "200" ]] || fail "Heartbeat $cycle returned HTTP $HEARTBEAT_STATUS: $(cat "$TMP_DIR/heartbeat-$cycle.json")"

    BECAME_ONLINE="$(json_field became_online "$TMP_DIR/heartbeat-$cycle.json")"
    if (( cycle == 1 )); then
        [[ "$BECAME_ONLINE" == "True" ]] || fail "First heartbeat should create the online transition."
    else
        [[ "$BECAME_ONLINE" == "False" ]] || fail "Repeated heartbeat unexpectedly created another online transition."
    fi

    log "Heartbeat $cycle/$HEARTBEAT_CYCLES accepted by Flask A"
    if (( cycle < HEARTBEAT_CYCLES )); then
        sleep "$HEARTBEAT_INTERVAL_SECONDS"
    fi
done

wait_for_pattern "$TMP_DIR/sse-b.events" "event: user_online" 10 "user_online event on SSE B"
wait_for_pattern "$TMP_DIR/sse-b.events" "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE B"
wait_for_pattern "$TMP_DIR/sse-a.events" "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE A"

PRESENCE_STATUS="$(curl --silent --show-error \
    --output "$TMP_DIR/presence-online.json" \
    --write-out '%{http_code}' \
    "$BASE_B/rooms/$ROOM_ID/presence")"
[[ "$PRESENCE_STATUS" == "200" ]] || fail "Presence query returned HTTP $PRESENCE_STATUS."
PRESENCE_COUNT="$(json_field count "$TMP_DIR/presence-online.json")"
[[ "$PRESENCE_COUNT" == "1" ]] || fail "Expected one online user before stopping heartbeats; got $PRESENCE_COUNT."

# -----------------------------------------------------------------------------
# 6. Stop heartbeats, wait strictly more than 30 seconds, then allow one worker
#    interval plus a margin for the cleanup worker to publish user_offline.
# -----------------------------------------------------------------------------
WAIT_AFTER_HEARTBEAT_SECONDS=$((OFFLINE_TIMEOUT_SECONDS + 1))
OFFLINE_WAIT_SECONDS=$((CLEANUP_INTERVAL_SECONDS + OFFLINE_GRACE_SECONDS))
log "Stopping heartbeats for $USER_ID. Waiting ${WAIT_AFTER_HEARTBEAT_SECONDS}s (> ${OFFLINE_TIMEOUT_SECONDS}s timeout)..."
sleep "$WAIT_AFTER_HEARTBEAT_SECONDS"

wait_for_pattern "$TMP_DIR/sse-b.events" "event: user_offline" "$OFFLINE_WAIT_SECONDS" "user_offline event on SSE B"
wait_for_pattern "$TMP_DIR/sse-b.events" "\"user_id\":\"$USER_ID\"" 3 "offline user ID on SSE B"
wait_for_pattern "$TMP_DIR/sse-a.events" "event: user_offline" 5 "user_offline event on SSE A"

PRESENCE_STATUS="$(curl --silent --show-error \
    --output "$TMP_DIR/presence-offline.json" \
    --write-out '%{http_code}' \
    "$BASE_B/rooms/$ROOM_ID/presence")"
[[ "$PRESENCE_STATUS" == "200" ]] || fail "Final presence query returned HTTP $PRESENCE_STATUS."
PRESENCE_COUNT="$(json_field count "$TMP_DIR/presence-offline.json")"
[[ "$PRESENCE_COUNT" == "0" ]] || fail "Expected zero online users after expiration; got $PRESENCE_COUNT."

OFFLINE_EVENT_COUNT="$(grep --fixed-strings --count 'event: user_offline' "$TMP_DIR/sse-b.events" || true)"
[[ "$OFFLINE_EVENT_COUNT" == "1" ]] || fail "Expected exactly one user_offline event on SSE B; got $OFFLINE_EVENT_COUNT."

log "Presence is offline and exactly one user_offline event was received."
log "Demo completed successfully. Room $ROOM_ID remains in Redis for inspection."
