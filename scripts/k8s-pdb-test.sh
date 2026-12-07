#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-pdb-test.sh — Prove PodDisruptionBudget minAvailable=1 enforcement
# Uses Kubernetes Eviction API on inventory-service (2 replicas), expecting
# eviction 1 -> accepted (201) and immediate eviction 2 -> rejected (429),
# then waits until both replicas are Ready again.
# =============================================================================
set -euo pipefail

NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"
DEPLOYMENT="inventory-service"

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

cleanup() {
    echo "[k8s-pdb-test] Ensuring deployment/${DEPLOYMENT} has both replicas Ready..."
    kubectl -n "$NAMESPACE" rollout status "deployment/${DEPLOYMENT}" --timeout=180s || true
    kubectl -n "$NAMESPACE" get pods -l "app.kubernetes.io/name=${DEPLOYMENT}" -o wide || true
}
trap cleanup EXIT INT TERM

echo "=== [k8s-pdb-test] Checking initial replicas & PDB for ${DEPLOYMENT} ==="
kubectl -n "$NAMESPACE" get pdb "$DEPLOYMENT"
kubectl -n "$NAMESPACE" rollout status "deployment/${DEPLOYMENT}" --timeout=120s

PODS_RAW=$(kubectl -n "$NAMESPACE" get pods -l "app.kubernetes.io/name=${DEPLOYMENT}" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
POD1=$(printf '%s\n' "$PODS_RAW" | sed -n '1p')
POD2=$(printf '%s\n' "$PODS_RAW" | sed -n '2p')

if [ -z "$POD1" ] || [ -z "$POD2" ]; then
    echo "[ERROR] Expected at least 2 replicas for ${DEPLOYMENT}, found: ${PODS_RAW}" >&2
    exit 1
fi
echo "[INFO] Targeting Pod 1=${POD1}, Pod 2=${POD2}"

evict_pod() {
    local pod="$1"
    local tmp_out rc
    tmp_out=$(mktemp)
    set +e
    kubectl create --raw "/api/v1/namespaces/${NAMESPACE}/pods/${pod}/eviction" -f - >"$tmp_out" 2>&1 <<JSON
{
  "apiVersion": "policy/v1",
  "kind": "Eviction",
  "metadata": {
    "name": "${pod}",
    "namespace": "${NAMESPACE}"
  }
}
JSON
    rc=$?
    set -e
    cat "$tmp_out"
    rm -f "$tmp_out"
    return "$rc"
}

t0=$(python3 -c 'import time; print(int(time.time()*1000))')
set +e
OUT1=$(evict_pod "$POD1")
RC1=$?
set -e
t1=$(python3 -c 'import time; print(int(time.time()*1000))')
echo "[EVICT 1] pod=${POD1} expected=ACCEPT(rc=0) observed_rc=${RC1} elapsed=$((t1 - t0))ms"
echo "  response: ${OUT1}"
if [ "$RC1" -ne 0 ]; then
    echo "[FAIL] First eviction should have been accepted by PDB!" >&2
    exit 1
fi

# Immediately attempt second eviction while POD1 replacement is not Ready yet
t2=$(python3 -c 'import time; print(int(time.time()*1000))')
set +e
OUT2=$(evict_pod "$POD2")
RC2=$?
set -e
t3=$(python3 -c 'import time; print(int(time.time()*1000))')
echo "[EVICT 2] pod=${POD2} expected=429(TooManyRequests) observed_rc=${RC2} elapsed=$((t3 - t2))ms"
echo "  response: ${OUT2}"

if [ "$RC2" -eq 0 ]; then
    echo "[FAIL] Second eviction was accepted instead of being blocked by PDB!" >&2
    exit 1
fi
if ! echo "$OUT2" | grep -qiE "429|TooManyRequests|disruption budget|Cannot evict pod"; then
    echo "[FAIL] Second eviction failed for unexpected reason (expected 429 TooManyRequests PDB violation): ${OUT2}" >&2
    exit 1
fi

echo "[PASS] PodDisruptionBudget allowed 1st eviction (${POD1}) and blocked 2nd eviction (${POD2}) with 429 while replacement was not Ready."
