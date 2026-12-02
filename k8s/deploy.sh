#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-real-time-chat}"
IMAGE="real-time-chat:local"
KUBE_CONTEXT="kind-${CLUSTER_NAME}"
NODE_IMAGE="${KIND_NODE_IMAGE:-kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}"

kube() {
    kubectl --context "$KUBE_CONTEXT" "$@"
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || {
        printf 'Required command not found: %s\n' "$1" >&2
        exit 1
    }
}

for command in docker kind kubectl; do
    require_command "$command"
done

# Do not create kind clusters or kubeconfig files as root. They must belong to
# the normal developer account so kind and kubectl use the same HOME/config.
if [[ "${EUID}" -eq 0 ]]; then
    cat >&2 <<'MESSAGE'
[p6] Do not run this script with sudo.
     Configure Docker access for your normal user (docker group or rootless
     Docker), open a new login session, then execute ./k8s/deploy.sh again.
     Running kind with sudo creates kubeconfig under /root/.kube/config.
MESSAGE
    exit 1
fi

if ! docker info >/dev/null 2>&1; then
    cat >&2 <<'MESSAGE'
[p6] The current user cannot access the Docker daemon.
     For the standard rootful Docker installation on Arch Linux, run:
       sudo usermod -aG docker "$USER"
     Then log out and log back in (or start a new shell with: newgrp docker).
     Verify access with: docker info
     Warning: membership in the docker group grants root-equivalent control
     over the Docker daemon. Do not add untrusted users to this group.
MESSAGE
    exit 1
fi

cd "$ROOT_DIR"

printf '\n[p6] Building application image: %s\n' "$IMAGE"
docker build -t "$IMAGE" .

if ! kind get clusters | grep -Fxq "$CLUSTER_NAME"; then
    printf '\n[p6] Creating kind cluster: %s\n' "$CLUSTER_NAME"
    kind create cluster \
        --name "$CLUSTER_NAME" \
        --image "$NODE_IMAGE" \
        --config k8s/kind-config.yaml \
        --wait 180s
else
    printf '\n[p6] Reusing existing kind cluster: %s\n' "$CLUSTER_NAME"
fi

# If the cluster was created by another account (for example, an earlier
# accidental `sudo ./k8s/deploy.sh`), export its kubeconfig for this user.
if ! kubectl config get-contexts -o name | grep -Fxq "$KUBE_CONTEXT"; then
    cat >&2 <<MESSAGE
[p6] The kind cluster '$CLUSTER_NAME' exists, but context '$KUBE_CONTEXT'
     is missing from this user's kubeconfig.
     Run:
       mkdir -p "\$HOME/.kube"
       kind export kubeconfig --name "$CLUSTER_NAME" --kubeconfig "\$HOME/.kube/config"
     Then rerun this script as the normal user.
MESSAGE
    exit 1
fi

kube cluster-info

printf '\n[p6] Loading the local application image into kind\n'
kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"

# kind v0.33.0's node image already installs its own Local Path Provisioner
# and a default StorageClass named `standard`. Do not apply Rancher's upstream
# manifest over it: both deployments use the same resource names, but their
# pod templates/images/config differ. Replacing the built-in deployment causes
# an unnecessary rollout and can leave the old provisioner pod terminating.
printf '\n[p6] Checking kind built-in local-path provisioner and StorageClass\n'
if ! kube get deployment local-path-provisioner -n local-path-storage >/dev/null 2>&1; then
    printf '[p6] kind local-path-provisioner deployment was not found.\n' >&2
    printf '     Confirm that the cluster uses the pinned kind node image.\n' >&2
    exit 1
fi

if ! kube get storageclass standard >/dev/null 2>&1; then
    printf '[p6] StorageClass standard was not found in the kind cluster.\n' >&2
    exit 1
fi

kube rollout status deployment/local-path-provisioner \
    -n local-path-storage \
    --timeout=180s

printf '\n[p6] Applying Redis resources and application ConfigMap\n'
kube apply -f k8s/base/configmap.yaml
kube apply -f k8s/base/redis-pvc.yaml
kube apply -f k8s/base/redis-deployment.yaml
kube apply -f k8s/base/redis-service.yaml
kube rollout status deployment/redis --timeout=180s

printf '\n[p6] Applying Flask Deployment and Service\n'
kube apply -f k8s/base/flask-deployment.yaml
kube apply -f k8s/base/flask-service.yaml

# The image tag is intentionally stable for a local kind workflow. Restart
# the Deployment after loading it so a newly built image and changed ConfigMap
# environment values are picked up by existing Pods on every deployment.
kube rollout restart deployment/flask
kube rollout status deployment/flask --timeout=180s

printf '\n[p6] Installing Metrics Server for CPU-based HPA\n'
kube apply -f \
    https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.1/components.yaml

# This bypass is only for the local kind cluster's kubelet certificates.
# Do not use it in a production cluster; configure trusted kubelet certificates.
if ! kube get deployment metrics-server -n kube-system \
    -o jsonpath='{.spec.template.spec.containers[0].args}' \
    | grep -q -- '--kubelet-insecure-tls'; then
    kube patch deployment metrics-server \
        -n kube-system \
        --type='json' \
        -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi

kube rollout status deployment/metrics-server \
    -n kube-system \
    --timeout=180s

printf '\n[p6] Applying Horizontal Pod Autoscaler\n'
kube apply -f k8s/hpa.yaml

printf '\n[p6] Waiting for CPU metrics API\n'
kube wait \
    --for=condition=Available \
    apiservice/v1beta1.metrics.k8s.io \
    --timeout=180s

printf '\n[p6] Kubernetes resources\n'
kube get deployments,pods,services,pvc,hpa

printf '\n[p6] Deployment submitted. Check HPA metrics with:\n'
printf '     kubectl --context %s top pods\n' "$KUBE_CONTEXT"
printf '     kubectl --context %s get hpa flask-hpa --watch\n' "$KUBE_CONTEXT"
printf '\n[p6] Access the chat Service with:\n'
printf '     kubectl --context %s port-forward service/chat 5000:80\n' "$KUBE_CONTEXT"
printf '\n[p6] Run the existing two-replica demo with:\n'
printf '     ./k8s/demo-port-forward.sh\n'
