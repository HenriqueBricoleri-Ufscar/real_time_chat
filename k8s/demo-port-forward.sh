
#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${K8S_NAMESPACE:-default}"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-real-time-chat}"
KUBE_CONTEXT="kind-${CLUSTER_NAME}"

kube() {
    kubectl --context "$KUBE_CONTEXT" "$@"
}

# ---------------------------------------------------------------------------
# 1. Verificar dependências
# ---------------------------------------------------------------------------

for command in bash kubectl curl; do
    command -v "$command" >/dev/null 2>&1 || {
        printf 'Required command not found: %s\n' "$command" >&2
        exit 1
    }
done

# demo.sh não precisa ter permissão de execução.
# Ele será iniciado explicitamente pelo interpretador Bash.
if [[ ! -f "$ROOT_DIR/demo.sh" || ! -r "$ROOT_DIR/demo.sh" ]]; then
    printf 'Expected readable demo.sh at project root: %s/demo.sh\n' \
        "$ROOT_DIR" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 2. Verificar disponibilidade das portas locais
# ---------------------------------------------------------------------------

if curl --silent --fail --max-time 1 \
    http://127.0.0.1:5001/health/live >/dev/null 2>&1 \
    || curl --silent --fail --max-time 1 \
    http://127.0.0.1:5002/health/live >/dev/null 2>&1; then

    printf 'Ports 5001 or 5002 are already in use. Stop the existing processes first.\n' >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 3. Encontrar dois Pods Flask prontos
# ---------------------------------------------------------------------------

mapfile -t READY_PODS < <(
    kube get pods \
        -n "$NAMESPACE" \
        -l app=flask \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.phase}{"\t"}{.status.containerStatuses[0].ready}{"\n"}{end}' \
    | awk -F '\t' '$2 == "Running" && $3 == "true" { print $1 }'
)

if (( ${#READY_PODS[@]} < 2 )); then
    printf 'Expected at least two Ready Flask Pods; found %s.\n' \
        "${#READY_PODS[@]}" >&2

    kube get pods -n "$NAMESPACE" -l app=flask

    exit 1
fi

# ---------------------------------------------------------------------------
# 4. Gerenciar processos de port-forward
# ---------------------------------------------------------------------------

PF_A_PID=""
PF_B_PID=""

cleanup() {
    [[ -z "$PF_A_PID" ]] || kill "$PF_A_PID" 2>/dev/null || true
    [[ -z "$PF_B_PID" ]] || kill "$PF_B_PID" 2>/dev/null || true

    [[ -z "$PF_A_PID" ]] || wait "$PF_A_PID" 2>/dev/null || true
    [[ -z "$PF_B_PID" ]] || wait "$PF_B_PID" 2>/dev/null || true
}

trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# 5. Encaminhar cada Pod para uma porta diferente
# ---------------------------------------------------------------------------

printf '[k8s-demo] Forwarding Pod %s to localhost:5001\n' \
    "${READY_PODS[0]}"

kubectl --context "$KUBE_CONTEXT" port-forward \
    -n "$NAMESPACE" \
    "pod/${READY_PODS[0]}" \
    5001:5000 \
    --address 127.0.0.1 \
    > /tmp/real-time-chat-port-forward-a.log 2>&1 &

PF_A_PID=$!

printf '[k8s-demo] Forwarding Pod %s to localhost:5002\n' \
    "${READY_PODS[1]}"

kubectl --context "$KUBE_CONTEXT" port-forward \
    -n "$NAMESPACE" \
    "pod/${READY_PODS[1]}" \
    5002:5000 \
    --address 127.0.0.1 \
    > /tmp/real-time-chat-port-forward-b.log 2>&1 &

PF_B_PID=$!

# ---------------------------------------------------------------------------
# 6. Esperar até os dois Pods responderem
# ---------------------------------------------------------------------------

wait_for_endpoint() {
    local url="$1"
    local log_path="$2"
    local process_pid="$3"

    for _ in $(seq 1 60); do

        if ! kill -0 "$process_pid" 2>/dev/null; then
            printf 'kubectl port-forward exited unexpectedly. Log:\n' >&2
            cat "$log_path" >&2 || true
            return 1
        fi

        if curl --silent --fail --max-time 1 \
            "$url" >/dev/null 2>&1; then
            return 0
        fi

        sleep 1
    done

    printf 'Timed out waiting for %s\n' "$url" >&2
    cat "$log_path" >&2 || true

    return 1
}

wait_for_endpoint \
    "http://127.0.0.1:5001/health/ready" \
    /tmp/real-time-chat-port-forward-a.log \
    "$PF_A_PID"

wait_for_endpoint \
    "http://127.0.0.1:5002/health/ready" \
    /tmp/real-time-chat-port-forward-b.log \
    "$PF_B_PID"

# ---------------------------------------------------------------------------
# 7. Executar a demonstração distribuída
# ---------------------------------------------------------------------------

printf '\n[k8s-demo] Both selected Flask Pods are reachable.\n'
printf '[k8s-demo] Starting demo.sh\n\n'

cd "$ROOT_DIR"

# CORREÇÃO: executar explicitamente com Bash.
# Não exigir chmod +x em demo.sh.
bash "$ROOT_DIR/demo.sh"
