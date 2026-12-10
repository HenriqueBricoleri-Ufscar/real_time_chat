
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

STARTUP_TIMEOUT_SECONDS="${STARTUP_TIMEOUT_SECONDS:-25}"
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

SERVER_A_STARTED=0
SERVER_B_STARTED=0

ROOM_ID=""
ROOM_NAME=""

log() {
    printf '[demo] %s\n' "$*"
}

fail() {
    printf '[demo][ERROR] %s\n' "$*" >&2

    for name in a b; do
        local log_file="$TMP_DIR/server-$name.log"

        if [[ -f "$log_file" ]]; then
            printf '\n--- Flask %s log ---\n' "$name" >&2
            cat "$log_file" >&2
        fi

        local error_file="$TMP_DIR/sse-$name.err"

        if [[ -f "$error_file" ]]; then
            printf '\n--- SSE %s stderr ---\n' "$name" >&2
            cat "$error_file" >&2
        fi
    done

    exit 1
}

stop_process() {
    local pid="$1"

    [[ -n "$pid" ]] || return 0

    if ! kill -0 "$pid" 2>/dev/null; then
        return 0
    fi

    kill -TERM "$pid" 2>/dev/null || true

    for _ in {1..40}; do
        kill -0 "$pid" 2>/dev/null || return 0
        sleep 0.1
    done

    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

cleanup() {
    set +e

    stop_process "$SSE_A_PID"
    stop_process "$SSE_B_PID"

    if [[ "$SERVER_A_STARTED" == "1" ]]; then
        stop_process "$SERVER_A_PID"
    fi

    if [[ "$SERVER_B_STARTED" == "1" ]]; then
        stop_process "$SERVER_B_PID"
    fi

    if [[ "$KEEP_LOGS" == "1" ]]; then
        printf '[demo] Logs preserved at: %s\n' "$TMP_DIR"
    else
        rm -rf "$TMP_DIR"
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# -----------------------------------------------------------------------------
# Validate configuration
# -----------------------------------------------------------------------------

for command in curl "$PYTHON_BIN"; do
    command -v "$command" >/dev/null 2>&1 \
        || fail "Required command not found: $command"
done

[[ -f "$ROOT_DIR/run.py" ]] \
    || fail "run.py was not found."

[[ "$PORT_A" =~ ^[0-9]+$ ]] \
    || fail "PORT_A must be numeric."

[[ "$PORT_B" =~ ^[0-9]+$ ]] \
    || fail "PORT_B must be numeric."

[[ "$PORT_A" != "$PORT_B" ]] \
    || fail "The two Flask instances must use different ports."

[[ "$HEARTBEAT_CYCLES" =~ ^[1-9][0-9]*$ ]] \
    || fail "HEARTBEAT_CYCLES must be a positive integer."

[[ "$HEARTBEAT_INTERVAL_SECONDS" =~ ^[1-9][0-9]*$ ]] \
    || fail "HEARTBEAT_INTERVAL_SECONDS must be positive."

# This demonstration launches both processes locally.
EXPECTED_BASE_A="http://127.0.0.1:$PORT_A"
EXPECTED_BASE_B="http://127.0.0.1:$PORT_B"

[[ "$BASE_A" == "$EXPECTED_BASE_A" ]] \
    || fail "BASE_A must be $EXPECTED_BASE_A for this local demonstration."

[[ "$BASE_B" == "$EXPECTED_BASE_B" ]] \
    || fail "BASE_B must be $EXPECTED_BASE_B for this local demonstration."

port_is_open() {
    "$PYTHON_BIN" -c '
import socket
import sys

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(0.3)

try:
    sys.exit(
        0 if sock.connect_ex(("127.0.0.1", int(sys.argv[1]))) == 0
        else 1
    )
finally:
    sock.close()
' "$1"
}

# Do not silently reuse an old process.
if port_is_open "$PORT_A"; then
    fail "Port $PORT_A is already occupied. Stop the existing instance before running the demo."
fi

if port_is_open "$PORT_B"; then
    fail "Port $PORT_B is already occupied. Stop the existing instance before running the demo."
fi

# -----------------------------------------------------------------------------
# HTTP helpers
# -----------------------------------------------------------------------------

http_status() {
    local url="$1"

    curl --silent --show-error --max-time 3 \
        --output /dev/null \
        --write-out '%{http_code}' \
        "$url" 2>/dev/null || true
}

request_json() {
    local method="$1"
    local url="$2"
    local payload="$3"
    local output_file="$4"

    curl --silent --show-error \
        --max-time 5 \
        --request "$method" \
        --header 'Content-Type: application/json' \
        --data "$payload" \
        --output "$output_file" \
        --write-out '%{http_code}' \
        "$url"
}

json_field() {
    local field="$1"
    local file="$2"

    "$PYTHON_BIN" -c '
import json
import sys

with open(sys.argv[2], encoding="utf-8") as file:
    value = json.load(file)[sys.argv[1]]

if isinstance(value, (dict, list)):
    print(json.dumps(value))
else:
    print(value)
' "$field" "$file"
}

# -----------------------------------------------------------------------------
# Start exactly two independent Flask instances.
# Both inherit the same Redis environment and read the same project .env.
# -----------------------------------------------------------------------------

wait_for_server() {
    local base_url="$1"
    local port="$2"
    local pid="$3"
    local log_file="$4"

    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
    local status

    while (( SECONDS < deadline )); do

        status="$(http_status "$base_url/health/ready")"

        if [[ "$status" == "200" ]]; then
            log "Flask and Redis Pub/Sub ready at $base_url"
            return 0
        fi

        if ! kill -0 "$pid" 2>/dev/null; then
            fail "Flask process on port $port exited during startup."
        fi

        sleep 0.25
    done

    fail "Flask instance on port $port did not become ready."
}

start_instance() {
    local name="$1"
    local port="$2"
    local base_url="$3"
    local log_file="$TMP_DIR/server-$name.log"

    log "Starting independent Flask instance $name on port $port"

    APP_HOST=127.0.0.1 \
    FLASK_DEBUG=0 \
    PYTHONUNBUFFERED=1 \
        "$PYTHON_BIN" run.py "$port" \
        >"$log_file" 2>&1 &

    local pid=$!

    if [[ "$name" == "a" ]]; then
        SERVER_A_PID="$pid"
        SERVER_A_STARTED=1
    else
        SERVER_B_PID="$pid"
        SERVER_B_STARTED=1
    fi

    wait_for_server "$base_url" "$port" "$pid" "$log_file"
}

start_instance a "$PORT_A" "$BASE_A"
start_instance b "$PORT_B" "$BASE_B"

# -----------------------------------------------------------------------------
# Create a room through Flask A and verify shared state through Flask B.
# -----------------------------------------------------------------------------

ROOM_NAME="demo-$(date +%Y%m%d-%H%M%S)-$$"

ROOM_PAYLOAD="$(
    "$PYTHON_BIN" -c '
import json
import sys
print(json.dumps({"name": sys.argv[1]}))
' "$ROOM_NAME"
)"

ROOM_STATUS="$(
    request_json POST \
        "$BASE_A/rooms" \
        "$ROOM_PAYLOAD" \
        "$TMP_DIR/room.json"
)"

[[ "$ROOM_STATUS" == "201" ]] \
    || fail "Room creation returned HTTP $ROOM_STATUS."

ROOM_ID="$(
    json_field room "$TMP_DIR/room.json" |
    "$PYTHON_BIN" -c '
import json
import sys
print(json.load(sys.stdin)["id"])
'
)"

log "Created room $ROOM_ID through Flask A."

ROOMS_STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/rooms-b.json" \
        --write-out '%{http_code}' \
        "$BASE_B/rooms"
)"

[[ "$ROOMS_STATUS" == "200" ]] \
    || fail "Flask B could not list rooms: HTTP $ROOMS_STATUS."

ROOM_VISIBLE_ON_B="$(
    "$PYTHON_BIN" -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as file:
    payload = json.load(file)

room_id = str(sys.argv[2])

found = any(
    str(room.get("id")) == room_id
    for room in payload.get("rooms", [])
)

print(found)
' "$TMP_DIR/rooms-b.json" "$ROOM_ID"
)"

[[ "$ROOM_VISIBLE_ON_B" == "True" ]] \
    || fail "Room $ROOM_ID created by A is not visible in B. The instances do not appear to share the same Redis state."

log "Confirmed: room $ROOM_ID is visible through both Flask instances."

# -----------------------------------------------------------------------------
# SSE helpers
# -----------------------------------------------------------------------------

wait_for_sse_ready() {
    local name="$1"
    local pid="$2"
    local headers_file="$3"
    local base_url="$4"

    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))

    while (( SECONDS < deadline )); do

        if grep -Eqi \
            '^HTTP/[0-9.]+ 200([[:space:]]|$)' \
            "$headers_file" 2>/dev/null \
            && grep -Eqi \
            '^Content-Type:[[:space:]]*text/event-stream' \
            "$headers_file" 2>/dev/null; then

            log "SSE client $name connected to $base_url"
            return 0
        fi

        if ! kill -0 "$pid" 2>/dev/null; then
            fail "SSE client $name exited before receiving HTTP 200."
        fi

        sleep 0.1
    done

    fail "SSE client $name failed to establish its stream."
}

start_sse() {
    local name="$1"
    local base_url="$2"

    local events_file="$TMP_DIR/sse-$name.events"
    local headers_file="$TMP_DIR/sse-$name.headers"
    local errors_file="$TMP_DIR/sse-$name.err"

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

    wait_for_sse_ready \
        "$name" \
        "$pid" \
        "$headers_file" \
        "$base_url"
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

    printf '\n--- SSE capture: %s ---\n' "$description" >&2
    cat "$file" >&2 || true

    fail "Timed out waiting for $description."
}

# -----------------------------------------------------------------------------
# 1. Open both SSE clients.
# -----------------------------------------------------------------------------

start_sse a "$BASE_A"
start_sse b "$BASE_B"

# -----------------------------------------------------------------------------
# 2. Send a message through A and verify delivery to A and B.
# -----------------------------------------------------------------------------

MESSAGE_AUTHOR="demo-user"
MESSAGE_A_CONTENT="message-from-A-$ROOM_ID-$$"

MESSAGE_A_PAYLOAD="$(
    "$PYTHON_BIN" -c '
import json
import sys

print(json.dumps({
    "author": sys.argv[1],
    "content": sys.argv[2]
}))
' "$MESSAGE_AUTHOR" "$MESSAGE_A_CONTENT"
)"

MESSAGE_A_KEY="demo-message-a-$ROOM_ID-$$"

MESSAGE_A_STATUS="$(
    curl --silent --show-error \
        --max-time 5 \
        --request POST "$BASE_A/rooms/$ROOM_ID/messages" \
        --header 'Content-Type: application/json' \
        --header "Idempotency-Key: $MESSAGE_A_KEY" \
        --data "$MESSAGE_A_PAYLOAD" \
        --output "$TMP_DIR/message-a.json" \
        --write-out '%{http_code}'
)"

[[ "$MESSAGE_A_STATUS" == "201" ]] \
    || fail "Message creation through A returned HTTP $MESSAGE_A_STATUS."

MESSAGE_A_SEQ="$(
    json_field message "$TMP_DIR/message-a.json" |
    "$PYTHON_BIN" -c '
import json
import sys
print(json.load(sys.stdin)["seq"])
'
)"

[[ "$MESSAGE_A_SEQ" == "1" ]] \
    || fail "Unexpected first message sequence: $MESSAGE_A_SEQ."

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "$MESSAGE_A_CONTENT" 10 "message from A on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "$MESSAGE_A_CONTENT" 10 "message from A on SSE B"

log "Message created through A reached both SSE clients."

# -----------------------------------------------------------------------------
# 3. Send a message through B and verify delivery to A and B.
# -----------------------------------------------------------------------------

MESSAGE_B_CONTENT="message-from-B-$ROOM_ID-$$"

MESSAGE_B_PAYLOAD="$(
    "$PYTHON_BIN" -c '
import json
import sys

print(json.dumps({
    "author": sys.argv[1],
    "content": sys.argv[2]
}))
' "$MESSAGE_AUTHOR" "$MESSAGE_B_CONTENT"
)"

MESSAGE_B_KEY="demo-message-b-$ROOM_ID-$$"

MESSAGE_B_STATUS="$(
    curl --silent --show-error \
        --max-time 5 \
        --request POST "$BASE_B/rooms/$ROOM_ID/messages" \
        --header 'Content-Type: application/json' \
        --header "Idempotency-Key: $MESSAGE_B_KEY" \
        --data "$MESSAGE_B_PAYLOAD" \
        --output "$TMP_DIR/message-b.json" \
        --write-out '%{http_code}'
)"

[[ "$MESSAGE_B_STATUS" == "201" ]] \
    || fail "Message creation through B returned HTTP $MESSAGE_B_STATUS."

MESSAGE_B_SEQ="$(
    json_field message "$TMP_DIR/message-b.json" |
    "$PYTHON_BIN" -c '
import json
import sys
print(json.load(sys.stdin)["seq"])
'
)"

[[ "$MESSAGE_B_SEQ" == "2" ]] \
    || fail "Unexpected second message sequence: $MESSAGE_B_SEQ."

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "$MESSAGE_B_CONTENT" 10 "message from B on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "$MESSAGE_B_CONTENT" 10 "message from B on SSE B"

log "Message created through B reached both SSE clients."

# -----------------------------------------------------------------------------
# 4. Delete the first message through B.
# -----------------------------------------------------------------------------

DELETE_PAYLOAD="$(
    "$PYTHON_BIN" -c '
import json
import sys
print(json.dumps({"author": sys.argv[1]}))
' "$MESSAGE_AUTHOR"
)"

DELETE_STATUS="$(
    request_json DELETE \
        "$BASE_B/rooms/$ROOM_ID/messages/$MESSAGE_A_SEQ" \
        "$DELETE_PAYLOAD" \
        "$TMP_DIR/delete.json"
)"

[[ "$DELETE_STATUS" == "200" ]] \
    || fail "Deletion through B returned HTTP $DELETE_STATUS."

DELETE_RESULT="$(
    json_field message "$TMP_DIR/delete.json"
)"

DELETE_CONFIRMED="$(
    printf '%s' "$DELETE_RESULT" |
    "$PYTHON_BIN" -c '
import json
import sys
message = json.load(sys.stdin)
print(message["deleted"])
'
)"

[[ "$DELETE_CONFIRMED" == "True" ]] \
    || fail "Message deletion was not confirmed."

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "event: delete" 10 "delete event on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "event: delete" 10 "delete event on SSE B"

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "\"message_seq\":$MESSAGE_A_SEQ" 10 "deleted message sequence on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "\"message_seq\":$MESSAGE_A_SEQ" 10 "deleted message sequence on SSE B"

# Verify the tombstone by querying through A.
MESSAGES_STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/messages-after-delete.json" \
        --write-out '%{http_code}' \
        "$BASE_A/rooms/$ROOM_ID/messages?after_seq=0"
)"

[[ "$MESSAGES_STATUS" == "200" ]] \
    || fail "Could not verify deleted message through A."

TOMBSTONE_CONFIRMED="$(
    "$PYTHON_BIN" -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as file:
    payload = json.load(file)

sequence = int(sys.argv[2])

message = next(
    (item for item in payload["messages"] if item["seq"] == sequence),
    None
)

print(
    message is not None
    and message["deleted"] is True
    and message["content"] is None
)
' "$TMP_DIR/messages-after-delete.json" "$MESSAGE_A_SEQ"
)"

[[ "$TOMBSTONE_CONFIRMED" == "True" ]] \
    || fail "Deleted message tombstone is not visible through A."

log "Message deletion was propagated and its tombstone is shared."

# -----------------------------------------------------------------------------
# 5. Register presence through A and verify it through B.
# -----------------------------------------------------------------------------

USER_ID="demo-presence-$ROOM_ID-$$"

HEARTBEAT_PAYLOAD="$(
    "$PYTHON_BIN" -c '
import json
import sys
print(json.dumps({"user_id": sys.argv[1]}))
' "$USER_ID"
)"

for ((cycle = 1; cycle <= HEARTBEAT_CYCLES; cycle++)); do

    HEARTBEAT_STATUS="$(
        request_json POST \
            "$BASE_A/rooms/$ROOM_ID/heartbeat" \
            "$HEARTBEAT_PAYLOAD" \
            "$TMP_DIR/heartbeat-$cycle.json"
    )"

    [[ "$HEARTBEAT_STATUS" == "200" ]] \
        || fail "Heartbeat $cycle returned HTTP $HEARTBEAT_STATUS."

    BECAME_ONLINE="$(
        json_field became_online "$TMP_DIR/heartbeat-$cycle.json"
    )"

    if (( cycle == 1 )); then
        [[ "$BECAME_ONLINE" == "True" ]] \
            || fail "First heartbeat should generate user_online."
    else
        [[ "$BECAME_ONLINE" == "False" ]] \
            || fail "Repeated heartbeat generated an unexpected online transition."
    fi

    log "Heartbeat $cycle/$HEARTBEAT_CYCLES accepted by A."

    if (( cycle < HEARTBEAT_CYCLES )); then
        sleep "$HEARTBEAT_INTERVAL_SECONDS"
    fi
done

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "event: user_online" 10 "user_online event on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "event: user_online" 10 "user_online event on SSE B"

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "\"user_id\":\"$USER_ID\"" 10 "online user ID on SSE B"

# Read presence through the other replica.
PRESENCE_STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/presence-online.json" \
        --write-out '%{http_code}' \
        "$BASE_B/rooms/$ROOM_ID/presence"
)"

[[ "$PRESENCE_STATUS" == "200" ]] \
    || fail "Presence query through B returned HTTP $PRESENCE_STATUS."

PRESENCE_COUNT="$(
    json_field count "$TMP_DIR/presence-online.json"
)"

[[ "$PRESENCE_COUNT" == "1" ]] \
    || fail "Expected one online user; got $PRESENCE_COUNT."

ONLINE_USER_PRESENT="$(
    "$PYTHON_BIN" -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as file:
    payload = json.load(file)

user_id = sys.argv[2]

print(any(
    user["user_id"] == user_id
    for user in payload["users"]
))
' "$TMP_DIR/presence-online.json" "$USER_ID"
)"

[[ "$ONLINE_USER_PRESENT" == "True" ]] \
    || fail "Presence user is missing from B."

# Repeat heartbeat through B. It must not generate another online event.
REPEATED_HEARTBEAT_STATUS="$(
    request_json POST \
        "$BASE_B/rooms/$ROOM_ID/heartbeat" \
        "$HEARTBEAT_PAYLOAD" \
        "$TMP_DIR/repeated-heartbeat.json"
)"

[[ "$REPEATED_HEARTBEAT_STATUS" == "200" ]] \
    || fail "Repeated heartbeat through B failed."

REPEATED_BECAME_ONLINE="$(
    json_field became_online "$TMP_DIR/repeated-heartbeat.json"
)"

[[ "$REPEATED_BECAME_ONLINE" == "False" ]] \
    || fail "Repeated heartbeat unexpectedly generated user_online."

log "Presence registered through A and confirmed through B."

# -----------------------------------------------------------------------------
# 6. Stop heartbeats and wait for the cleanup worker to publish offline.
# -----------------------------------------------------------------------------

WAIT_AFTER_HEARTBEAT_SECONDS=$((OFFLINE_TIMEOUT_SECONDS + 1))

OFFLINE_WAIT_SECONDS=$(
    (CLEANUP_INTERVAL_SECONDS + OFFLINE_GRACE_SECONDS)
)

log "Stopping heartbeats. Waiting ${WAIT_AFTER_HEARTBEAT_SECONDS}s for expiration."

sleep "$WAIT_AFTER_HEARTBEAT_SECONDS"

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "event: user_offline" "$OFFLINE_WAIT_SECONDS" "user_offline event on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "event: user_offline" "$OFFLINE_WAIT_SECONDS" "user_offline event on SSE B"

wait_for_pattern "$TMP_DIR/sse-a.events" \
    "\"user_id\":\"$USER_ID\"" 5 "offline user ID on SSE A"

wait_for_pattern "$TMP_DIR/sse-b.events" \
    "\"user_id\":\"$USER_ID\"" 5 "offline user ID on SSE B"

# Verify final presence through B.
FINAL_PRESENCE_STATUS="$(
    curl --silent --show-error \
        --output "$TMP_DIR/presence-offline.json" \
        --write-out '%{http_code}' \
        "$BASE_B/rooms/$ROOM_ID/presence"
)"

[[ "$FINAL_PRESENCE_STATUS" == "200" ]] \
    || fail "Final presence query returned HTTP $FINAL_PRESENCE_STATUS."

FINAL_PRESENCE_COUNT="$(
    json_field count "$TMP_DIR/presence-offline.json"
)"

[[ "$FINAL_PRESENCE_COUNT" == "0" ]] \
    || fail "Expected zero online users; got $FINAL_PRESENCE_COUNT."

# -----------------------------------------------------------------------------
# 7. Verify exactly one presence transition on each SSE client.
# -----------------------------------------------------------------------------

for name in a b; do

    events_file="$TMP_DIR/sse-$name.events"

    ONLINE_COUNT="$(
        grep --fixed-strings --count \
            'event: user_online' \
            "$events_file" || true
    )"

    OFFLINE_COUNT="$(
        grep --fixed-strings --count \
            'event: user_offline' \
            "$events_file" || true
    )"

    [[ "$ONLINE_COUNT" == "1" ]] \
        || fail "Expected one user_online event on SSE $name; got $ONLINE_COUNT."

    [[ "$OFFLINE_COUNT" == "1" ]] \
        || fail "Expected one user_offline event on SSE $name; got $OFFLINE_COUNT."

done

# -----------------------------------------------------------------------------
# 8. Verify global event sequence and ordering on both streams.
# -----------------------------------------------------------------------------

assert_sse_sequence() {
    local file="$1"

    "$PYTHON_BIN" - "$file" <<'PY'
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    raw = stream.read().replace("\r\n", "\n")

events = []

for block in raw.split("\n\n"):
    fields = {}

    for line in block.splitlines():
        if not line or line.startswith(":"):
            continue

        field, separator, value = line.partition(":")

        if not separator:
            continue

        if value.startswith(" "):
            value = value[1:]

        if field in {"id", "event"}:
            fields[field] = value

    if "id" in fields and "event" in fields:
        events.append((int(fields["id"]), fields["event"]))

expected = [
    (1, "message"),
    (2, "message"),
    (3, "delete"),
    (4, "user_online"),
    (5, "user_offline"),
]

if events != expected:
    raise SystemExit(
        f"Unexpected SSE event sequence.\n"
        f"Expected: {expected}\n"
        f"Actual:   {events}"
    )

print("SSE event sequence validated:", events)
PY
}

assert_sse_sequence "$TMP_DIR/sse-a.events"
assert_sse_sequence "$TMP_DIR/sse-b.events"

# Both processes must still be alive after the complete demonstration.
kill -0 "$SERVER_A_PID" 2>/dev/null \
    || fail "Flask A exited unexpectedly."

kill -0 "$SERVER_B_PID" 2>/dev/null \
    || fail "Flask B exited unexpectedly."

log "Both Flask instances received all events in the correct order."
log "Message creation, deletion and presence propagation verified."
log "Demo completed successfully. Room $ROOM_ID remains in Redis."
