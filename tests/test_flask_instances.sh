
#!/usr/bin/env bash

set -euo pipefail

BASE_A="http://127.0.0.1:5001"
BASE_B="http://127.0.0.1:5002"

if [[ -z "${ROOM_ID:-}" ]]; then
    echo "Usage: ROOM_ID=<existing_room_id> bash tests/test_two_flask_instances.sh"
    exit 1
fi

MESSAGE_ENDPOINT="/rooms/${ROOM_ID}/messages"

new_idempotency_key() {
    python3 -c 'import uuid; print(uuid.uuid4())'
}

send_message() {
    local base_url="$1"
    local author="$2"
    local content="$3"
    local key="$4"

    echo
    echo "Sending message to ${base_url}"
    echo "Author: ${author}"
    echo "Content: ${content}"

    curl -sS \
        -X POST "${base_url}${MESSAGE_ENDPOINT}" \
        -H "Content-Type: application/json" \
        -H "Idempotency-Key: ${key}" \
        -d "$(jq -n \
            --arg author "$author" \
            --arg content "$content" \
            '{author: $author, content: $content}')" \
        -w "\nHTTP Status: %{http_code}\n"

    echo
}

echo "========================================"
echo " Two Flask instances - Pub/Sub test"
echo "========================================"

echo
echo "[1/4] Checking Flask A..."

curl -sS "${BASE_A}/rooms" -o /dev/null
echo "Flask A is responding."

echo
echo "[2/4] Checking Flask B..."

curl -sS "${BASE_B}/rooms" -o /dev/null
echo "Flask B is responding."

echo
echo "[3/4] Sending message through Flask A..."

send_message \
    "$BASE_A" \
    "Client-A" \
    "Message sent through Flask A" \
    "$(new_idempotency_key)"

echo
echo "[4/4] Sending message through Flask B..."

send_message \
    "$BASE_B" \
    "Client-B" \
    "Message sent through Flask B" \
    "$(new_idempotency_key)"

echo
echo "========================================"
echo " Requests completed."
echo " Check the logs of both Flask processes."
echo "========================================"
