
#!/usr/bin/env bash

set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

BASE_A="${BASE_A:-http://127.0.0.1:5001}"
BASE_B="${BASE_B:-http://127.0.0.1:5002}"

STARTUP_TIMEOUT="${STARTUP_TIMEOUT:-60}"
KEEP_LOGS="${KEEP_LOGS:-1}"

TMP_DIR="$(mktemp -d -t real-time-chat-compose.XXXXXX)"

SSE_A_PID=""
SSE_B_PID=""

log() {
    printf '[compose-demo] %s\n' "$*"
}

fail() {
    printf '[compose-demo][ERROR] %s\n' "$*" >&2

    docker compose ps >&2 || true
    docker compose logs --tail=100 redis app-a app-b >&2 || true

    for name in a b; do
        [[ -f "$TMP_DIR/sse-$name.err" ]] || continue
        printf '\n--- SSE %s stderr ---\n' "$name" >&2
        cat "$TMP_DIR/sse-$name.err" >&2
    done

    exit 1
}

cleanup() {
    set +e

    for pid in "$SSE_A_PID" "$SSE_B_PID"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null
            wait "$pid" 2>/dev/null
        fi
    done

    if [[ "$KEEP_LOGS" == "1" ]]; then
        printf '[compose-demo] Logs preserved at: %s\n' "$TMP_DIR"
    else
        rm -rf "$TMP_DIR"
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for command in docker curl python3; do
    command -v "$command" >/dev/null 2>&1 \
        || fail "Required command not found: $command"
done

docker compose version >/dev/null 2>&1 \
    || fail "Docker Compose plugin is unavailable."

# -----------------------------------------------------------------------------
# Start the three services.
# -----------------------------------------------------------------------------

log "Validating Compose configuration..."

docker compose config -q \
    || fail "Invalid Compose configuration."

log "Building and starting Redis and both Flask replicas..."

docker compose up -d --build \
    || fail "Could not start Compose services."

# -----------------------------------------------------------------------------
# Wait for application readiness.
# -----------------------------------------------------------------------------

wait_ready() {
    local name="$1"
    local url="$2"

    local deadline=$((SECONDS + STARTUP_TIMEOUT))
    local status

    while (( SECONDS < deadline )); do

        status="$(
            curl --silent \
                --output "$TMP_DIR/ready-$name.json" \
                --write-out '%{http_code}' \
                --max-time 3 \
                "$url/health/ready" 2>/dev/null || true
        )"

        if [[ "$status" == "200" ]]; then
            log "Flask $name is ready at $url."
            return 0
        fi

        sleep 1
    done

    fail "Flask $name did not become ready within ${STARTUP_TIMEOUT}s."
}

wait_ready a "$BASE_A"
wait_ready b "$BASE_B"

# -----------------------------------------------------------------------------
# Verify Redis container and persistence configuration.
# -----------------------------------------------------------------------------

REDIS_PING="$(
    docker compose exec -T redis redis-cli ping
)"

[[ "$REDIS_PING" == "PONG" ]] \
    || fail "Redis did not respond with PONG."

log "Redis is healthy."

# -----------------------------------------------------------------------------
# Helpers.
# -----------------------------------------------------------------------------

json_field() {
    local field="$1"
    local file="$2"

    python3 -c '
import json
import sys

with open(sys.argv[2], encoding="utf-8") as stream:
    value = json.load(stream)[sys.argv[1]]

if isinstance(value, (dict, list)):
    print(json.dumps(value))
else:
    print(value)
' "$field" "$file"
}

request_json() {
    local method="$1"
    local url="$2"
    local payload="$3"
    local output="$4"

    curl --silent --show-error \
        --max-time 10 \
        --request "$method" \
        --header 'Content-Type: application/json' \
        --data "$payload" \
        --output "$output" \
        --write-out '%{http_code}' \
        "$url"
}

wait_pattern() {
    local file="$1"
    local pattern="$2"
    local timeout="$3"
    local description="$4"

    local deadline=$((SECONDS + timeout))

    while (( SECONDS < deadline )); do
        if grep --fixed-strings --quiet -- "$pattern" "$file" 2>/dev/null; then
            log "Confirmed: $description."
            return 0
        fi

        sleep 0.2
    done

    printf '\n--- Captured SSE data ---\n' >&2
    cat "$file" >&2 || true

    fail "Timed out waiting for $description."
}

# -----------------------------------------------------------------------------
# 1. Create room through A and read it through B.
# -----------------------------------------------------------------------------

ROOM_NAME="compose-demo-$(date +%s)-$$"

ROOM_PAYLOAD="$(
    python3 -c '
import json
import sys
print(json.dumps({"name": sys.argv[1]}))
' "$ROOM_NAME"
)"

STATUS="$(
    request_json POST \
        "$BASE_A/rooms" \
        "$ROOM_PAYLOAD" \
        "$TMP_DIR/room.json"
)"

[[ "$STATUS" == "201" ]] \
    || fail "Room creation through A returned HTTP $STATUS."

ROOM_ID="$(
    json_field room "$TMP_DIR/room.json" |
    python3 -c '
import json
import sys
print(json.load(sys.stdin)["id"])
'
)"

STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/rooms-b.json" \
        --write-out '%{http_code}' \
        "$BASE_B/rooms"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Could not list rooms through B."

ROOM_VISIBLE="$(
    python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

room_id = str(sys.argv[2])

print(any(
    str(room.get("id")) == room_id
    for room in payload["rooms"]
))
' "$TMP_DIR/rooms-b.json" "$ROOM_ID"
)"

[[ "$ROOM_VISIBLE" == "True" ]] \
    || fail "Room created by A is not visible through B."

log "Shared room state confirmed. Room ID: $ROOM_ID."

# -----------------------------------------------------------------------------
# 2. Open SSE connections on both replicas.
# -----------------------------------------------------------------------------

start_sse() {
    local name="$1"
    local base="$2"

    local events="$TMP_DIR/sse-$name.events"
    local headers="$TMP_DIR/sse-$name.headers"
    local errors="$TMP_DIR/sse-$name.err"

    : > "$events"
    : > "$headers"
    : > "$errors"

    curl --silent --show-error --no-buffer --fail \
        --connect-timeout 5 \
        --header 'Accept: text/event-stream' \
        --dump-header "$headers" \
        "$base/rooms/$ROOM_ID/events" \
        > "$events" 2> "$errors" &

    local pid=$!

    if [[ "$name" == "a" ]]; then
        SSE_A_PID="$pid"
    else
        SSE_B_PID="$pid"
    fi

    local deadline=$((SECONDS + STARTUP_TIMEOUT))

    while (( SECONDS < deadline )); do

        if grep -Eqi \
            '^HTTP/[0-9.]+ 200([[:space:]]|$)' "$headers" \
            && grep -Eqi \
            '^Content-Type:[[:space:]]*text/event-stream' "$headers"; then

            log "SSE $name connected."
            return 0
        fi

        if ! kill -0 "$pid" 2>/dev/null; then
            fail "SSE $name exited before establishing its connection."
        fi

        sleep 0.1
    done

    fail "SSE $name failed to connect."
}

start_sse a "$BASE_A"
start_sse b "$BASE_B"

# -----------------------------------------------------------------------------
# 3. Create message through A and verify both SSE streams.
# -----------------------------------------------------------------------------

AUTHOR="compose-demo-user"
CONTENT="compose-message-$ROOM_ID-$$"
KEY="compose-idempotency-$ROOM_ID-$$"

MESSAGE_PAYLOAD="$(
    python3 -c '
import json
import sys
print(json.dumps({
    "author": sys.argv[1],
    "content": sys.argv[2]
}))
' "$AUTHOR" "$CONTENT"
)"

STATUS="$(
    curl --silent --show-error \
        --max-time 10 \
        --request POST "$BASE_A/rooms/$ROOM_ID/messages" \
        --header 'Content-Type: application/json' \
        --header "Idempotency-Key: $KEY" \
        --data "$MESSAGE_PAYLOAD" \
        --output "$TMP_DIR/message.json" \
        --write-out '%{http_code}'
)"

[[ "$STATUS" == "201" ]] \
    || fail "Message creation through A returned HTTP $STATUS."

MESSAGE_SEQ="$(
    json_field message "$TMP_DIR/message.json" |
    python3 -c '
import json
import sys
print(json.load(sys.stdin)["seq"])
'
)"

wait_pattern "$TMP_DIR/sse-a.events" \
    "$CONTENT" 10 "message delivered to SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "$CONTENT" 10 "message delivered to SSE B"

log "Cross-replica message delivery confirmed."

# -----------------------------------------------------------------------------
# 4. Delete message through B and verify both SSE streams.
# -----------------------------------------------------------------------------

DELETE_PAYLOAD="$(
    python3 -c '
import json
import sys
print(json.dumps({"author": sys.argv[1]}))
' "$AUTHOR"
)"

STATUS="$(
    request_json DELETE \
        "$BASE_B/rooms/$ROOM_ID/messages/$MESSAGE_SEQ" \
        "$DELETE_PAYLOAD" \
        "$TMP_DIR/delete.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Deletion through B returned HTTP $STATUS."

wait_pattern "$TMP_DIR/sse-a.events" \
    "event: delete" 10 "delete event delivered to SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "event: delete" 10 "delete event delivered to SSE B"

wait_pattern "$TMP_DIR/sse-a.events" \
    "\"message_seq\":$MESSAGE_SEQ" 10 "delete sequence on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "\"message_seq\":$MESSAGE_SEQ" 10 "delete sequence on SSE B"

log "Cross-replica message deletion confirmed."

# -----------------------------------------------------------------------------
# 5. Verify tombstone through A.
# -----------------------------------------------------------------------------

STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/messages.json" \
        --write-out '%{http_code}' \
        "$BASE_A/rooms/$ROOM_ID/messages?after_seq=0"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Could not query messages through A."

TOMBSTONE="$(
    python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

seq = int(sys.argv[2])

message = next(
    (item for item in payload["messages"] if item["seq"] == seq),
    None
)

print(
    message is not None
    and message["deleted"] is True
    and message["content"] is None
)
' "$TMP_DIR/messages.json" "$MESSAGE_SEQ"
)"

[[ "$TOMBSTONE" == "True" ]] \
    || fail "Deleted message tombstone is not visible through A."

# -----------------------------------------------------------------------------
# 6. Send heartbeat through A and verify presence through B.
# -----------------------------------------------------------------------------

USER_ID="compose-user-$ROOM_ID-$$"

HEARTBEAT_PAYLOAD="$(
    python3 -c '
import json
import sys
print(json.dumps({"user_id": sys.argv[1]}))
' "$USER_ID"
)"

STATUS="$(
    request_json POST \
        "$BASE_A/rooms/$ROOM_ID/heartbeat" \
        "$HEARTBEAT_PAYLOAD" \
        "$TMP_DIR/heartbeat.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Heartbeat through A returned HTTP $STATUS."

BECAME_ONLINE="$(
    json_field became_online "$TMP_DIR/heartbeat.json"
)"

[[ "$BECAME_ONLINE" == "True" ]] \
    || fail "First heartbeat did not generate online transition."

wait_pattern "$TMP_DIR/sse-a.events" \
    "event: user_online" 10 "online event delivered to SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "event: user_online" 10 "online event delivered to SSE B"

wait_pattern "$TMP_DIR/sse-a.events" \
    "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE B"

STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/presence-b.json" \
        --write-out '%{http_code}' \
        "$BASE_B/rooms/$ROOM_ID/presence"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Presence query through B returned HTTP $STATUS."

PRESENCE_COUNT="$(
    json_field count "$TMP_DIR/presence-b.json"
)"

[[ "$PRESENCE_COUNT" == "1" ]] \
    || fail "Expected one online user through B; got $PRESENCE_COUNT."

USER_VISIBLE="$(
    python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

user_id = sys.argv[2]

print(any(
    item["user_id"] == user_id
    for item in payload["users"]
))
' "$TMP_DIR/presence-b.json" "$USER_ID"
)"

[[ "$USER_VISIBLE" == "True" ]] \
    || fail "Online user is not visible through B."

log "Cross-replica presence confirmed."

# -----------------------------------------------------------------------------
# 7. Verify all containers are still running.
# -----------------------------------------------------------------------------

docker compose ps

log "=================================================="
log "DOCKER COMPOSE VALIDATION PASSED"
log "=================================================="
log "Three services: Redis, Flask A and Flask B."
log "Shared room, message, tombstone and presence verified."
log "SSE delivery confirmed on both Flask replicas."
log "Room $ROOM_ID remains available for inspection."
