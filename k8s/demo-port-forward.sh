
#!/usr/bin/env bash

set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

NAMESPACE="${K8S_NAMESPACE:-default}"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-real-time-chat}"
KUBE_CONTEXT="kind-${CLUSTER_NAME}"

LOCAL_PORT_A="${K8S_PORT_A:-15001}"
LOCAL_PORT_B="${K8S_PORT_B:-15002}"

STARTUP_TIMEOUT="${K8S_STARTUP_TIMEOUT:-90}"
METRICS_TIMEOUT="${K8S_METRICS_TIMEOUT:-90}"
REDIS_DB="${REDIS_DB:-13}"

TMP_DIR="$(mktemp -d -t real-time-chat-k8s.XXXXXX)"

PF_A_PID=""
PF_B_PID=""

POD_A=""
POD_B=""

BASE_A="http://127.0.0.1:${LOCAL_PORT_A}"
BASE_B="http://127.0.0.1:${LOCAL_PORT_B}"

log() {
    printf '[k8s-validation] %s\n' "$*"
}

kube() {
    kubectl --context "$KUBE_CONTEXT" "$@"
}

fail() {
    printf '\n[k8s-validation][ERROR] %s\n' "$*" >&2

    printf '\n--- Nodes ---\n' >&2
    kube get nodes -o wide >&2 || true

    printf '\n--- System pods ---\n' >&2
    kube get pods -n kube-system -o wide >&2 || true

    printf '\n--- Application pods ---\n' >&2
    kube get pods -n "$NAMESPACE" -o wide >&2 || true

    printf '\n--- Deployments, Services, PVC and HPA ---\n' >&2
    kube get deployments,services,pvc,hpa -n "$NAMESPACE" >&2 || true

    for pod in "$POD_A" "$POD_B"; do
        [[ -n "$pod" ]] || continue

        printf '\n--- Logs: %s ---\n' "$pod" >&2
        kube logs -n "$NAMESPACE" "$pod" \
            --all-containers=true --tail=100 >&2 || true
    done

    printf '\n--- Redis logs ---\n' >&2
    kube logs -n "$NAMESPACE" deployment/redis \
        --tail=100 >&2 || true

    for name in a b; do
        if [[ -f "$TMP_DIR/port-forward-$name.log" ]]; then
            printf '\n--- Port-forward %s ---\n' "$name" >&2
            cat "$TMP_DIR/port-forward-$name.log" >&2 || true
        fi

        if [[ -f "$TMP_DIR/sse-$name.err" ]]; then
            printf '\n--- SSE %s stderr ---\n' "$name" >&2
            cat "$TMP_DIR/sse-$name.err" >&2 || true
        fi
    done

    printf '\nDiagnostic files: %s\n' "$TMP_DIR" >&2
    exit 1
}

stop_pid() {
    local pid="${1:-}"

    [[ -n "$pid" ]] || return 0

    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
}

cleanup() {
    set +e

    stop_pid "$PF_A_PID"
    stop_pid "$PF_B_PID"

    if [[ "${KEEP_K8S_LOGS:-0}" != "1" ]]; then
        rm -rf "$TMP_DIR"
    else
        printf '[k8s-validation] Logs preserved at: %s\n' "$TMP_DIR"
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# -----------------------------------------------------------------------------
# 1. Dependencies and cluster context
# -----------------------------------------------------------------------------

for command in kubectl curl python3; do
    command -v "$command" >/dev/null 2>&1 \
        || fail "Required command not found: $command"
done

if ! kubectl config get-contexts -o name \
    | grep -Fxq "$KUBE_CONTEXT"; then
    fail "Kube context '$KUBE_CONTEXT' is missing."
fi

log "Checking Kubernetes API..."

kube cluster-info >/dev/null \
    || fail "Kubernetes API is unavailable."

# -----------------------------------------------------------------------------
# 2. Cluster and CNI health
# -----------------------------------------------------------------------------

log "Checking node readiness..."

kube get nodes -o json > "$TMP_DIR/nodes.json"

python3 - "$TMP_DIR/nodes.json" <<'PY' \
    || fail "At least one Kubernetes node is not Ready."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

nodes = payload.get("items", [])

if not nodes:
    raise SystemExit("No Kubernetes nodes found.")

not_ready = []

for node in nodes:
    conditions = node.get("status", {}).get("conditions", [])
    ready = next(
        (item.get("status") for item in conditions
         if item.get("type") == "Ready"),
        "Unknown",
    )

    if ready != "True":
        not_ready.append(node["metadata"]["name"])

if not_ready:
    raise SystemExit("Nodes not Ready: " + ", ".join(not_ready))

print(f"All {len(nodes)} node(s) are Ready.")
PY

log "Checking core cluster networking components..."

kube get pods -n kube-system -o json > "$TMP_DIR/system-pods.json"

python3 - "$TMP_DIR/system-pods.json" <<'PY' \
    || fail "A required CNI, kube-proxy or CoreDNS Pod is not ready."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

pods = [
    pod for pod in payload.get("items", [])
    if not pod.get("metadata", {}).get("deletionTimestamp")
]

required_prefixes = ("kindnet-", "kube-proxy-", "coredns-")

for prefix in required_prefixes:
    matches = [
        pod for pod in pods
        if pod.get("metadata", {}).get("name", "").startswith(prefix)
    ]

    if not matches:
        raise SystemExit(f"No system Pod found with prefix {prefix}")

    for pod in matches:
        name = pod["metadata"]["name"]
        phase = pod.get("status", {}).get("phase")
        statuses = pod.get("status", {}).get("containerStatuses", [])

        if phase != "Running" or not statuses:
            raise SystemExit(
                f"{name} is not Running or has no container status."
            )

        if not all(container.get("ready", False) for container in statuses):
            raise SystemExit(f"{name} has a container that is not Ready.")

    print(f"{prefix}: {len(matches)} ready Pod(s).")
PY

# -----------------------------------------------------------------------------
# 3. Flask Deployment: at least two ready replicas
# -----------------------------------------------------------------------------

log "Checking Flask Deployment..."

kube get deployment flask -n "$NAMESPACE" -o json \
    > "$TMP_DIR/flask-deployment.json"

python3 - "$TMP_DIR/flask-deployment.json" <<'PY' \
    || fail "Flask Deployment does not have two available replicas."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    deployment = json.load(stream)

spec = deployment.get("spec", {})
status = deployment.get("status", {})

desired = spec.get("replicas", 1)
ready = status.get("readyReplicas", 0)
available = status.get("availableReplicas", 0)

print(
    f"Flask replicas: desired={desired}, "
    f"ready={ready}, available={available}"
)

if desired < 2 or ready < 2 or available < 2:
    raise SystemExit("Expected at least two ready and available replicas.")
PY

# -----------------------------------------------------------------------------
# 4. Redis: independent Deployment, Service and persistent volume
# -----------------------------------------------------------------------------

log "Checking Redis Deployment..."

kube get deployment redis -n "$NAMESPACE" -o json \
    > "$TMP_DIR/redis-deployment.json"

python3 - "$TMP_DIR/redis-deployment.json" <<'PY' \
    || fail "Redis must have exactly one available replica."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    deployment = json.load(stream)

spec = deployment.get("spec", {})
status = deployment.get("status", {})

desired = spec.get("replicas", 1)
ready = status.get("readyReplicas", 0)
available = status.get("availableReplicas", 0)

print(
    f"Redis replicas: desired={desired}, "
    f"ready={ready}, available={available}"
)

if desired != 1 or ready != 1 or available != 1:
    raise SystemExit("Expected exactly one ready Redis replica.")
PY

log "Checking Redis persistent volume..."

kube get pvc redis-data -n "$NAMESPACE" -o json \
    > "$TMP_DIR/redis-pvc.json"

python3 - "$TMP_DIR/redis-pvc.json" <<'PY' \
    || fail "Redis PVC is not Bound."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    pvc = json.load(stream)

phase = pvc.get("status", {}).get("phase")
storage_class = pvc.get("spec", {}).get("storageClassName")

print(f"Redis PVC: phase={phase}, storageClass={storage_class}")

if phase != "Bound":
    raise SystemExit("Redis PVC is not Bound.")

if storage_class != "standard":
    raise SystemExit("Unexpected Redis PVC StorageClass.")
PY

log "Checking Redis Service and actual Redis response..."

kube get service redis -n "$NAMESPACE" -o json \
    > "$TMP_DIR/redis-service.json"

kube get endpoints redis -n "$NAMESPACE" -o json \
    > "$TMP_DIR/redis-endpoints.json"

python3 - "$TMP_DIR/redis-service.json" "$TMP_DIR/redis-endpoints.json" <<'PY' \
    || fail "Redis Service is not correctly exposing its Pod."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    service = json.load(stream)

with open(sys.argv[2], encoding="utf-8") as stream:
    endpoints = json.load(stream)

if service.get("spec", {}).get("type") != "ClusterIP":
    raise SystemExit("Redis Service must be ClusterIP.")

addresses = [
    address
    for subset in endpoints.get("subsets", [])
    for address in subset.get("addresses", [])
]

print(f"Redis Service ready endpoints: {len(addresses)}")

if len(addresses) != 1:
    raise SystemExit("Expected exactly one ready Redis endpoint.")
PY

REDIS_PING="$(
    kube exec -n "$NAMESPACE" deployment/redis -- \
        redis-cli -n "$REDIS_DB" ping
)"

[[ "$REDIS_PING" == "PONG" ]] \
    || fail "Redis did not respond with PONG in DB $REDIS_DB."

# -----------------------------------------------------------------------------
# 5. Shared Redis configuration
# -----------------------------------------------------------------------------

log "Checking Flask ConfigMap..."

kube get configmap chat-config -n "$NAMESPACE" -o json \
    > "$TMP_DIR/configmap.json"

python3 - "$TMP_DIR/configmap.json" <<'PY' \
    || fail "Flask ConfigMap does not point to the shared Redis Service."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    config = json.load(stream).get("data", {})

expected = {
    "APP_HOST": "0.0.0.0",
    "REDIS_HOST": "redis",
    "REDIS_PORT": "6379",
    "REDIS_DB": "13",
}

for key, value in expected.items():
    actual = config.get(key)
    print(f"{key}={actual}")

    if actual != value:
        raise SystemExit(
            f"Expected {key}={value!r}, received {actual!r}"
        )
PY

# -----------------------------------------------------------------------------
# 6. Service endpoints must expose at least two Flask Pods.
# -----------------------------------------------------------------------------

log "Checking Flask Service endpoints..."

kube get service chat -n "$NAMESPACE" -o json \
    > "$TMP_DIR/chat-service.json"

kube get endpoints chat -n "$NAMESPACE" -o json \
    > "$TMP_DIR/chat-endpoints.json"

python3 - "$TMP_DIR/chat-service.json" "$TMP_DIR/chat-endpoints.json" <<'PY' \
    || fail "Flask Service does not have two ready Pod endpoints."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    service = json.load(stream)

with open(sys.argv[2], encoding="utf-8") as stream:
    endpoints = json.load(stream)

if service.get("spec", {}).get("type") != "ClusterIP":
    raise SystemExit("Flask Service must be ClusterIP.")

addresses = [
    address
    for subset in endpoints.get("subsets", [])
    for address in subset.get("addresses", [])
]

pod_names = [
    address.get("targetRef", {}).get("name")
    for address in addresses
]

print("Flask ready endpoints:", ", ".join(pod_names))

if len(addresses) < 2:
    raise SystemExit("Expected at least two ready Flask Service endpoints.")
PY

# -----------------------------------------------------------------------------
# 7. Select two different ready Pods.
# -----------------------------------------------------------------------------

kube get pods -n "$NAMESPACE" -l app=flask -o json \
    > "$TMP_DIR/flask-pods.json"

mapfile -t READY_PODS < <(
    python3 - "$TMP_DIR/flask-pods.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

for pod in payload.get("items", []):
    status = pod.get("status", {})
    containers = status.get("containerStatuses", [])

    if status.get("phase") != "Running" or not containers:
        continue

    if not all(container.get("ready", False) for container in containers):
        continue

    if pod.get("metadata", {}).get("deletionTimestamp"):
        continue

    print(pod["metadata"]["name"])
PY
)

if (( ${#READY_PODS[@]} < 2 )); then
    fail "Could not select two different ready Flask Pods."
fi

POD_A="${READY_PODS[0]}"
POD_B="${READY_PODS[1]}"

[[ "$POD_A" != "$POD_B" ]] \
    || fail "The selected Flask Pods are not distinct."

log "Selected Flask Pod A: $POD_A"
log "Selected Flask Pod B: $POD_B"

# -----------------------------------------------------------------------------
# 8. HPA and metrics-server
# -----------------------------------------------------------------------------

log "Checking Metrics Server API..."

kube wait \
    --for=condition=Available \
    apiservice/v1beta1.metrics.k8s.io \
    --timeout="${METRICS_TIMEOUT}s" \
    >/dev/null \
    || fail "Metrics API did not become Available."

kube get hpa flask-hpa -n "$NAMESPACE" -o json \
    > "$TMP_DIR/hpa.json"

python3 - "$TMP_DIR/hpa.json" <<'PY' \
    || fail "HPA minimum/maximum replica configuration is invalid."
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    hpa = json.load(stream)

spec = hpa.get("spec", {})
minimum = spec.get("minReplicas", 1)
maximum = spec.get("maxReplicas", 1)

print(f"HPA replicas: min={minimum}, max={maximum}")

if minimum != 2 or maximum < 2:
    raise SystemExit("HPA must keep at least two Flask replicas.")
PY

kube top pods -n "$NAMESPACE" -l app=flask \
    > "$TMP_DIR/flask-metrics.txt" \
    || fail "Metrics Server cannot provide Flask Pod CPU/memory metrics."

cat "$TMP_DIR/flask-metrics.txt"

# -----------------------------------------------------------------------------
# 9. Local port checks
# -----------------------------------------------------------------------------

check_local_port() {
    local port="$1"

    python3 - "$port" <<'PY'
import socket
import sys

port = int(sys.argv[1])

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

try:
    sock.bind(("127.0.0.1", port))
except OSError:
    raise SystemExit(f"Local port {port} is already occupied.")
finally:
    sock.close()
PY
}

check_local_port "$LOCAL_PORT_A" \
    || fail "Choose a free K8s local port for Pod A."

check_local_port "$LOCAL_PORT_B" \
    || fail "Choose a free K8s local port for Pod B."

[[ "$LOCAL_PORT_A" != "$LOCAL_PORT_B" ]] \
    || fail "The two local ports must be different."

# -----------------------------------------------------------------------------
# 10. Port-forward directly to each Pod.
# -----------------------------------------------------------------------------

start_port_forward() {
    local name="$1"
    local pod="$2"
    local local_port="$3"
    local log_file="$TMP_DIR/port-forward-$name.log"

    log "Forwarding $pod to 127.0.0.1:$local_port"

    kube port-forward \
        -n "$NAMESPACE" \
        "pod/$pod" \
        "${local_port}:5000" \
        --address 127.0.0.1 \
        > "$log_file" 2>&1 &

    local pid=$!

    if [[ "$name" == "a" ]]; then
        PF_A_PID="$pid"
    else
        PF_B_PID="$pid"
    fi

    local deadline=$((SECONDS + STARTUP_TIMEOUT))
    local url="http://127.0.0.1:${local_port}/health/ready"

    while (( SECONDS < deadline )); do
        if ! kill -0 "$pid" 2>/dev/null; then
            fail "Port-forward to Pod $pod exited unexpectedly."
        fi

        local status
        status="$(
            curl --silent \
                --output "$TMP_DIR/ready-$name.json" \
                --write-out '%{http_code}' \
                --max-time 2 \
                "$url" 2>/dev/null || true
        )"

        if [[ "$status" == "200" ]]; then
            log "Pod $pod responds to /health/ready."
            return 0
        fi

        sleep 0.5
    done

    fail "Pod $pod did not become reachable through port-forward."
}

start_port_forward a "$POD_A" "$LOCAL_PORT_A"
start_port_forward b "$POD_B" "$LOCAL_PORT_B"

# -----------------------------------------------------------------------------
# 11. HTTP and JSON helpers
# -----------------------------------------------------------------------------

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

get_json() {
    local url="$1"
    local output="$2"

    curl --silent --show-error \
        --max-time 10 \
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

    printf '\n--- Captured event stream ---\n' >&2
    cat "$file" >&2 || true

    fail "Timed out waiting for $description."
}

# -----------------------------------------------------------------------------
# 12. Create a room through Pod A and read it through Pod B.
# -----------------------------------------------------------------------------

ROOM_NAME="k8s-demo-$(date +%s)-$$"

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
    || fail "Room creation through Pod A returned HTTP $STATUS."

ROOM_ID="$(
    python3 - "$TMP_DIR/room.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

print(payload["room"]["id"])
PY
)"

STATUS="$(
    get_json "$BASE_B/rooms" "$TMP_DIR/rooms-b.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "GET /rooms through Pod B returned HTTP $STATUS."

ROOM_VISIBLE="$(
    python3 - "$TMP_DIR/rooms-b.json" "$ROOM_ID" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

room_id = str(sys.argv[2])

print(any(
    str(room.get("id")) == room_id
    for room in payload.get("rooms", [])
))
PY
)"

[[ "$ROOM_VISIBLE" == "True" ]] \
    || fail "Room created by Pod A is not visible through Pod B."

log "Shared Redis state confirmed. Room ID: $ROOM_ID."

# -----------------------------------------------------------------------------
# 13. Open SSE streams on the two different Pods.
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
            '^HTTP/[0-9.]+ 200([[:space:]]|$)' "$headers" 2>/dev/null \
            && grep -Eqi \
            '^Content-Type:[[:space:]]*text/event-stream' \
            "$headers" 2>/dev/null; then

            log "SSE client $name connected to $base."
            return 0
        fi

        if ! kill -0 "$pid" 2>/dev/null; then
            fail "SSE client $name exited before receiving HTTP 200."
        fi

        sleep 0.1
    done

    fail "SSE client $name did not establish its connection."
}

start_sse a "$BASE_A"
start_sse b "$BASE_B"

# -----------------------------------------------------------------------------
# 14. Send a message through A and verify both Pods receive it.
# -----------------------------------------------------------------------------

AUTHOR="k8s-demo-user"
CONTENT_A="k8s-message-from-a-$ROOM_ID-$$"

PAYLOAD_A="$(
    python3 -c '
import json
import sys
print(json.dumps({
    "author": sys.argv[1],
    "content": sys.argv[2]
}))
' "$AUTHOR" "$CONTENT_A"
)"

KEY_A="k8s-idempotency-a-$ROOM_ID-$$"

STATUS="$(
    curl --silent --show-error \
        --max-time 10 \
        --request POST "$BASE_A/rooms/$ROOM_ID/messages" \
        --header 'Content-Type: application/json' \
        --header "Idempotency-Key: $KEY_A" \
        --data "$PAYLOAD_A" \
        --output "$TMP_DIR/message-a.json" \
        --write-out '%{http_code}'
)"

[[ "$STATUS" == "201" ]] \
    || fail "Message creation through Pod A returned HTTP $STATUS."

MESSAGE_SEQ_A="$(
    python3 - "$TMP_DIR/message-a.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    print(json.load(stream)["message"]["seq"])
PY
)"

wait_pattern "$TMP_DIR/sse-a.events" \
    "$CONTENT_A" 10 "message from Pod A on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "$CONTENT_A" 10 "message from Pod A on SSE B"

log "Message from Pod A reached both SSE clients."

# -----------------------------------------------------------------------------
# 15. Send a message through B and verify both Pods receive it.
# -----------------------------------------------------------------------------

CONTENT_B="k8s-message-from-b-$ROOM_ID-$$"

PAYLOAD_B="$(
    python3 -c '
import json
import sys
print(json.dumps({
    "author": sys.argv[1],
    "content": sys.argv[2]
}))
' "$AUTHOR" "$CONTENT_B"
)"

KEY_B="k8s-idempotency-b-$ROOM_ID-$$"

STATUS="$(
    curl --silent --show-error \
        --max-time 10 \
        --request POST "$BASE_B/rooms/$ROOM_ID/messages" \
        --header 'Content-Type: application/json' \
        --header "Idempotency-Key: $KEY_B" \
        --data "$PAYLOAD_B" \
        --output "$TMP_DIR/message-b.json" \
        --write-out '%{http_code}'
)"

[[ "$STATUS" == "201" ]] \
    || fail "Message creation through Pod B returned HTTP $STATUS."

wait_pattern "$TMP_DIR/sse-a.events" \
    "$CONTENT_B" 10 "message from Pod B on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "$CONTENT_B" 10 "message from Pod B on SSE B"

log "Message from Pod B reached both SSE clients."

# -----------------------------------------------------------------------------
# 16. Delete through B and verify tombstone through A.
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
        "$BASE_B/rooms/$ROOM_ID/messages/$MESSAGE_SEQ_A" \
        "$DELETE_PAYLOAD" \
        "$TMP_DIR/delete.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Message deletion through Pod B returned HTTP $STATUS."

wait_pattern "$TMP_DIR/sse-a.events" \
    "event: delete" 10 "delete event on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "event: delete" 10 "delete event on SSE B"

wait_pattern "$TMP_DIR/sse-a.events" \
    "\"message_seq\":$MESSAGE_SEQ_A" 10 "deleted sequence on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "\"message_seq\":$MESSAGE_SEQ_A" 10 "deleted sequence on SSE B"

STATUS="$(
    get_json "$BASE_A/rooms/$ROOM_ID/messages?after_seq=0" \
        "$TMP_DIR/messages-a.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Could not query messages through Pod A."

TOMBSTONE="$(
    python3 - "$TMP_DIR/messages-a.json" "$MESSAGE_SEQ_A" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

sequence = int(sys.argv[2])

message = next(
    (item for item in payload["messages"] if item["seq"] == sequence),
    None,
)

print(
    message is not None
    and message["deleted"] is True
    and message["content"] is None
)
PY
)"

[[ "$TOMBSTONE" == "True" ]] \
    || fail "Deleted message tombstone is not visible through Pod A."

log "Deletion and tombstone propagation confirmed."

# -----------------------------------------------------------------------------
# 17. Heartbeat through A and presence lookup through B.
# -----------------------------------------------------------------------------

USER_ID="k8s-presence-$ROOM_ID-$$"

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
    || fail "Heartbeat through Pod A returned HTTP $STATUS."

BECAME_ONLINE="$(
    python3 - "$TMP_DIR/heartbeat.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    print(json.load(stream)["became_online"])
PY
)"

[[ "$BECAME_ONLINE" == "True" ]] \
    || fail "First heartbeat did not generate an online transition."

wait_pattern "$TMP_DIR/sse-a.events" \
    "event: user_online" 10 "user_online on SSE A"

wait_pattern "$TMP_DIR/sse-b.events" \
    "event: user_online" 10 "user_online on SSE B"

STATUS="$(
    get_json "$BASE_B/rooms/$ROOM_ID/presence" \
        "$TMP_DIR/presence-b.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Presence lookup through Pod B returned HTTP $STATUS."

PRESENCE_RESULT="$(
    python3 - "$TMP_DIR/presence-b.json" "$USER_ID" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    payload = json.load(stream)

user_id = sys.argv[2]

present = any(
    user.get("user_id") == user_id
    for user in payload.get("users", [])
)

print(present and payload.get("count") == 1)
PY
)"

[[ "$PRESENCE_RESULT" == "True" ]] \
    || fail "Presence registered through A is not visible through B."

# A second heartbeat through B must not create another online transition.
STATUS="$(
    request_json POST \
        "$BASE_B/rooms/$ROOM_ID/heartbeat" \
        "$HEARTBEAT_PAYLOAD" \
        "$TMP_DIR/heartbeat-b.json"
)"

[[ "$STATUS" == "200" ]] \
    || fail "Repeated heartbeat through Pod B returned HTTP $STATUS."

BECAME_ONLINE_AGAIN="$(
    python3 - "$TMP_DIR/heartbeat-b.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    print(json.load(stream)["became_online"])
PY
)"

[[ "$BECAME_ONLINE_AGAIN" == "False" ]] \
    || fail "Repeated heartbeat generated an unexpected online transition."

log "Cross-Pod presence and heartbeat behavior confirmed."

# -----------------------------------------------------------------------------
# 18. Final status
# -----------------------------------------------------------------------------

for name in a b; do
    url="$BASE_A/health/ready"

    if [[ "$name" == "b" ]]; then
        url="$BASE_B/health/ready"
    fi

    STATUS="$(
        curl --silent --output /dev/null \
            --write-out '%{http_code}' \
            --max-time 3 "$url" 2>/dev/null || true
    )"

    [[ "$STATUS" == "200" ]] \
        || fail "Flask Pod $name is no longer ready."
done

log "Final Kubernetes resources:"
kube get deployments,pods,services,pvc,hpa -n "$NAMESPACE"

log "======================================================"
log "KUBERNETES VALIDATION PASSED"
log "======================================================"
log "Flask Pod A: $POD_A"
log "Flask Pod B: $POD_B"
log "Redis: one separate Deployment and Service."
log "Shared room state confirmed."
log "Messages delivered across both Redis Pub/Sub subscribers."
log "Delete event and tombstone confirmed."
log "Presence shared across the two Pods."
log "HPA and Metrics Server verified."
log "Room $ROOM_ID remains available for inspection."
