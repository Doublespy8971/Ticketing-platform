#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-netpol-test.sh — Prove Kubernetes NetworkPolicy enforcement
# Matrix of ALLOW and DENY connection checks (3s timeout) with per-source
# positive controls and a live sensitivity control on default-deny-all.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"
PROBE_NS="netpol-probe"
IMPERSONATE_POD="netpol-probe-notif"
PROBE_POD="netpol-probe-ext"
PROBE_IMAGE="ticketing/gateway-service:dev"
TIMEOUT_SEC=3

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

# Save current default-deny-all manifest so trap can always restore it
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ticketing-netpol.XXXXXX")"
DENY_BACKUP="${TMP_DIR}/default-deny-all.yaml"
DEFAULT_DENY_DELETED=0

if kubectl -n "$NAMESPACE" get networkpolicy default-deny-all >/dev/null 2>&1; then
    kubectl -n "$NAMESPACE" get networkpolicy default-deny-all -o yaml \
        | python3 -c '
import json, sys, subprocess
raw = subprocess.check_output(["kubectl", "-n", "'"$NAMESPACE"'", "get", "networkpolicy", "default-deny-all", "-o", "json"]).decode()
d = json.loads(raw)
for k in ("uid", "resourceVersion", "generation", "creationTimestamp", "managedFields"):
    d["metadata"].pop(k, None)
d["metadata"].get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
if not d["metadata"].get("annotations"):
    d["metadata"].pop("annotations", None)
print(json.dumps(d))
' > "$DENY_BACKUP"
else
    echo "[ERROR] NetworkPolicy 'default-deny-all' not found in namespace '${NAMESPACE}'. Deploy manifests first." >&2
    exit 1
fi

cleanup() {
    set +e
    if [ "$DEFAULT_DENY_DELETED" = "1" ] && [ -s "$DENY_BACKUP" ]; then
        kubectl apply -f "$DENY_BACKUP" >/dev/null 2>&1 || true
    fi
    kubectl -n "$NAMESPACE" delete pod "$IMPERSONATE_POD" --grace-period=0 --force >/dev/null 2>&1 || true
    kubectl delete namespace "$PROBE_NS" --timeout=60s >/dev/null 2>&1 || true
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

get_pod_by_app() {
    local app="$1"
    kubectl -n "$NAMESPACE" get pod -l "app.kubernetes.io/name=${app}" -o jsonpath='{.items[0].metadata.name}'
}

GW_POD=$(get_pod_by_app gateway-service)
INV_POD=$(get_pod_by_app inventory-service)
ORD_POD=$(get_pod_by_app order-service)
PAY_POD=$(get_pod_by_app payment-service)

if [ -z "$GW_POD" ] || [ -z "$INV_POD" ] || [ -z "$ORD_POD" ] || [ -z "$PAY_POD" ]; then
    echo "[ERROR] One or more Java application pods not found in namespace '${NAMESPACE}'." >&2
    exit 1
fi

echo "=== [k8s-netpol-test] Creating restricted throwaway probe pods ==="
kubectl delete namespace "$PROBE_NS" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
kubectl -n "$NAMESPACE" delete pod "$IMPERSONATE_POD" --ignore-not-found --grace-period=0 --force >/dev/null 2>&1 || true

cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: Namespace
metadata:
  name: ${PROBE_NS}
  labels:
    pod-security.kubernetes.io/enforce: restricted
    pod-security.kubernetes.io/enforce-version: latest
    pod-security.kubernetes.io/audit: restricted
    pod-security.kubernetes.io/warn: restricted
---
apiVersion: v1
kind: Pod
metadata:
  name: ${PROBE_POD}
  namespace: ${PROBE_NS}
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: probe
      image: ${PROBE_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sh", "-c", "sleep 600"]
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop:
            - ALL
      resources:
        requests:
          cpu: 10m
          memory: 16Mi
        limits:
          cpu: 100m
          memory: 64Mi
---
apiVersion: v1
kind: Pod
metadata:
  name: ${IMPERSONATE_POD}
  namespace: ${NAMESPACE}
  labels:
    app.kubernetes.io/name: notification-service
    app.kubernetes.io/part-of: ticketing-platform
spec:
  serviceAccountName: notification-service
  automountServiceAccountToken: false
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: probe
      image: ${PROBE_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sh", "-c", "sleep 600"]
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop:
            - ALL
      resources:
        requests:
          cpu: 10m
          memory: 16Mi
        limits:
          cpu: 100m
          memory: 64Mi
EOF

kubectl -n "$PROBE_NS" wait --for=condition=Ready "pod/${PROBE_POD}" --timeout=60s >/dev/null
kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${IMPERSONATE_POD}" --timeout=60s >/dev/null
echo "[OK] Probe pods ready: ${PROBE_NS}/${PROBE_POD}, ${NAMESPACE}/${IMPERSONATE_POD}"

TOTAL_PASS=0
TOTAL_FAIL=0
ALLOW_FILE="${TMP_DIR}/allow_sources.txt"
: > "$ALLOW_FILE"

measure_ms() {
    python3 -c 'import time; print(int(time.time()*1000))'
}

probe_nc() {
    local src_ns="$1" src_pod="$2" target_host="$3" target_port="$4"
    kubectl -n "$src_ns" exec "$src_pod" -- nc -z -w "$TIMEOUT_SEC" "$target_host" "$target_port" >/dev/null 2>&1
}

run_allow() {
    local src_label="$1" src_ns="$2" src_pod="$3" dst="$4" port="$5"
    local t0 t1 elapsed rc obs status
    t0=$(measure_ms)
    set +e
    probe_nc "$src_ns" "$src_pod" "$dst" "$port"
    rc=$?
    set -e
    t1=$(measure_ms)
    elapsed=$((t1 - t0))
    if [ "$rc" -eq 0 ]; then
        obs="CONNECTED"
        status="PASS"
        TOTAL_PASS=$((TOTAL_PASS + 1))
        echo "${src_label}" >> "$ALLOW_FILE"
    else
        obs="BLOCKED(rc=${rc})"
        status="FAIL"
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    fi
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=%-14s (%sms)\n" "$status" "$src_label" "$dst" "$port" "ALLOW" "$obs" "$elapsed"
}

run_deny() {
    local src_label="$1" src_ns="$2" src_pod="$3" dst="$4" port="$5"
    local t0 t1 elapsed rc obs status
    t0=$(measure_ms)
    set +e
    probe_nc "$src_ns" "$src_pod" "$dst" "$port"
    rc=$?
    set -e
    t1=$(measure_ms)
    elapsed=$((t1 - t0))
    local pos_ok=0
    if grep -Fxq "$src_label" "$ALLOW_FILE"; then
        pos_ok=1
    fi
    if [ "$rc" -ne 0 ] && [ "$pos_ok" -eq 1 ]; then
        obs="BLOCKED(rc=${rc})"
        status="PASS"
        TOTAL_PASS=$((TOTAL_PASS + 1))
    elif [ "$rc" -ne 0 ]; then
        obs="BLOCKED(NO_POS_CTRL)"
        status="FAIL"
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    else
        obs="CONNECTED"
        status="FAIL"
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    fi
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=%-18s (%sms)\n" "$status" "$src_label" "$dst" "$port" "DENY" "$obs" "$elapsed"
}

echo ""
echo "=== [k8s-netpol-test] ALLOW Matrix ==="
run_allow "gateway-service"      "$NAMESPACE" "$GW_POD"          "inventory-service.${NAMESPACE}.svc.cluster.local" 8081
run_allow "gateway-service"      "$NAMESPACE" "$GW_POD"          "order-service.${NAMESPACE}.svc.cluster.local"     8082
run_allow "gateway-service"      "$NAMESPACE" "$GW_POD"          "redis.${NAMESPACE}.svc.cluster.local"             6379
run_allow "inventory-service"    "$NAMESPACE" "$INV_POD"         "postgres-inventory.${NAMESPACE}.svc.cluster.local" 5432
run_allow "inventory-service"    "$NAMESPACE" "$INV_POD"         "redis.${NAMESPACE}.svc.cluster.local"             6379
run_allow "inventory-service"    "$NAMESPACE" "$INV_POD"         "kafka.${NAMESPACE}.svc.cluster.local"             9092
run_allow "order-service"        "$NAMESPACE" "$ORD_POD"         "postgres-order.${NAMESPACE}.svc.cluster.local"     5432
run_allow "order-service"        "$NAMESPACE" "$ORD_POD"         "kafka.${NAMESPACE}.svc.cluster.local"             9092
run_allow "payment-service"      "$NAMESPACE" "$PAY_POD"         "postgres-payment.${NAMESPACE}.svc.cluster.local"   5432
run_allow "payment-service"      "$NAMESPACE" "$PAY_POD"         "kafka.${NAMESPACE}.svc.cluster.local"             9092
run_allow "notification-impersonate" "$NAMESPACE" "$IMPERSONATE_POD" "kafka.${NAMESPACE}.svc.cluster.local"         9092
run_allow "notification-impersonate" "$NAMESPACE" "$IMPERSONATE_POD" "redis.${NAMESPACE}.svc.cluster.local"         6379
# Positive control for cross-namespace probe pod using the same nc binary before its DENY checks
run_allow "netpol-probe"         "$PROBE_NS"  "$PROBE_POD"       "kube-dns.kube-system.svc.cluster.local"           53

# Ingress ALLOW: HTTP token request through Traefik ingress at http://ticketing.localtest.me:8088
t0=$(measure_ms)
INGRESS_CODE=$(curl -sS -o /dev/null -w "%{http_code}" --max-time 5 \
    --resolve "ticketing.localtest.me:8088:127.0.0.1" \
    -H "Content-Type: application/json" \
    -d '{"userId":"11111111-1111-4111-8111-111111111111","roles":["USER"],"ttlSeconds":60}' \
    "http://ticketing.localtest.me:8088/api/v1/auth/token") || INGRESS_CODE="${INGRESS_CODE:-000}"
t1=$(measure_ms)
elapsed=$((t1 - t0))
if [ "$INGRESS_CODE" = "200" ]; then
    TOTAL_PASS=$((TOTAL_PASS + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=HTTP_%s (%sms)\n" "PASS" "host-ingress" "http://ticketing.localtest.me/api/v1/auth/token" "8088" "ALLOW" "$INGRESS_CODE" "$elapsed"
else
    TOTAL_FAIL=$((TOTAL_FAIL + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=HTTP_%s (%sms)\n" "FAIL" "host-ingress" "http://ticketing.localtest.me/api/v1/auth/token" "8088" "ALLOW" "$INGRESS_CODE" "$elapsed"
fi

echo ""
echo "=== [k8s-netpol-test] DENY Matrix ==="
run_deny "gateway-service"       "$NAMESPACE" "$GW_POD"          "postgres-inventory.${NAMESPACE}.svc.cluster.local" 5432
run_deny "gateway-service"       "$NAMESPACE" "$GW_POD"          "kafka.${NAMESPACE}.svc.cluster.local"             9092
run_deny "gateway-service"       "$NAMESPACE" "$GW_POD"          "payment-service.${NAMESPACE}.svc.cluster.local"   8083
run_deny "inventory-service"     "$NAMESPACE" "$INV_POD"         "postgres-order.${NAMESPACE}.svc.cluster.local"     5432
run_deny "inventory-service"     "$NAMESPACE" "$INV_POD"         "postgres-payment.${NAMESPACE}.svc.cluster.local"   5432
run_deny "inventory-service"     "$NAMESPACE" "$INV_POD"         "order-service.${NAMESPACE}.svc.cluster.local"     8082
run_deny "inventory-service"     "$NAMESPACE" "$INV_POD"         "payment-service.${NAMESPACE}.svc.cluster.local"   8083
run_deny "order-service"         "$NAMESPACE" "$ORD_POD"         "redis.${NAMESPACE}.svc.cluster.local"             6379
run_deny "order-service"         "$NAMESPACE" "$ORD_POD"         "postgres-inventory.${NAMESPACE}.svc.cluster.local" 5432
run_deny "order-service"         "$NAMESPACE" "$ORD_POD"         "inventory-service.${NAMESPACE}.svc.cluster.local" 8081
run_deny "payment-service"       "$NAMESPACE" "$PAY_POD"         "inventory-service.${NAMESPACE}.svc.cluster.local" 8081
run_deny "payment-service"       "$NAMESPACE" "$PAY_POD"         "redis.${NAMESPACE}.svc.cluster.local"             6379
run_deny "payment-service"       "$NAMESPACE" "$PAY_POD"         "postgres-order.${NAMESPACE}.svc.cluster.local"     5432

# No internet egress (1.1.1.1:443) from every application pod
run_deny "gateway-service"       "$NAMESPACE" "$GW_POD"          "1.1.1.1"                                          443
run_deny "inventory-service"     "$NAMESPACE" "$INV_POD"         "1.1.1.1"                                          443
run_deny "order-service"         "$NAMESPACE" "$ORD_POD"         "1.1.1.1"                                          443
run_deny "payment-service"       "$NAMESPACE" "$PAY_POD"         "1.1.1.1"                                          443
run_deny "notification-impersonate" "$NAMESPACE" "$IMPERSONATE_POD" "1.1.1.1"                                       443

# Cross-namespace ingress DENY from netpol-probe
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "gateway-service.${NAMESPACE}.svc.cluster.local"   8080
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "inventory-service.${NAMESPACE}.svc.cluster.local" 8081
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "payment-service.${NAMESPACE}.svc.cluster.local"   8083
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "postgres-inventory.${NAMESPACE}.svc.cluster.local" 5432
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "redis.${NAMESPACE}.svc.cluster.local"             6379
run_deny "netpol-probe"          "$PROBE_NS"  "$PROBE_POD"       "kafka.${NAMESPACE}.svc.cluster.local"             9092

echo ""
echo "=== [k8s-netpol-test] Sensitivity Control (delete default-deny-all, prove previously denied succeeds, restore) ==="
t0=$(measure_ms)
kubectl -n "$NAMESPACE" delete networkpolicy default-deny-all >/dev/null
DEFAULT_DENY_DELETED=1
# Poll briefly up to 10s for kube-router to reprogram iptables after removing default-deny-all
SENS_OK=0
for _ in $(seq 1 10); do
    if probe_nc "$PROBE_NS" "$PROBE_POD" "payment-service.${NAMESPACE}.svc.cluster.local" 8083; then
        SENS_OK=1
        break
    fi
    sleep 1
done
t1=$(measure_ms)
elapsed=$((t1 - t0))
if [ "$SENS_OK" -eq 1 ]; then
    TOTAL_PASS=$((TOTAL_PASS + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=CONNECTED (%sms)\n" "PASS" "sensitivity-no-deny" "payment-service.${NAMESPACE}.svc.cluster.local" "8083" "ALLOW" "$elapsed"
else
    TOTAL_FAIL=$((TOTAL_FAIL + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=STILL_BLOCKED (%sms)\n" "FAIL" "sensitivity-no-deny" "payment-service.${NAMESPACE}.svc.cluster.local" "8083" "ALLOW" "$elapsed"
fi

# Re-apply default-deny-all and verify block returns
kubectl apply -f "$DENY_BACKUP" >/dev/null
DEFAULT_DENY_DELETED=0
t0=$(measure_ms)
RESTORED_BLOCKED=0
for _ in $(seq 1 10); do
    if ! probe_nc "$PROBE_NS" "$PROBE_POD" "payment-service.${NAMESPACE}.svc.cluster.local" 8083; then
        RESTORED_BLOCKED=1
        break
    fi
    sleep 1
done
t1=$(measure_ms)
elapsed=$((t1 - t0))
if [ "$RESTORED_BLOCKED" -eq 1 ]; then
    TOTAL_PASS=$((TOTAL_PASS + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=BLOCKED (%sms)\n" "PASS" "sensitivity-restored" "payment-service.${NAMESPACE}.svc.cluster.local" "8083" "DENY" "$elapsed"
else
    TOTAL_FAIL=$((TOTAL_FAIL + 1))
    printf "%-4s | %-28s -> %-52s:%-5s | exp=%-5s obs=CONNECTED (%sms)\n" "FAIL" "sensitivity-restored" "payment-service.${NAMESPACE}.svc.cluster.local" "8083" "DENY" "$elapsed"
fi

echo ""
echo "=== [k8s-netpol-test] Summary: PASS=${TOTAL_PASS} FAIL=${TOTAL_FAIL} ==="
if [ "$TOTAL_FAIL" -ne 0 ]; then
    exit 1
fi
