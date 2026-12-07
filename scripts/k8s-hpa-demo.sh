#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-hpa-demo.sh — Optional HPA v2 live demo on inventory-service
# Temporarily applies an HPA (min=2, max=4, CPU=50%), drives load through the
# Traefik ingress for HPA_DEMO_DURATION_SEC (default 90s), prints replicas and
# CPU every 15s, and cleans up / restores 2 replicas on exit. Reports honestly
# without failing if scaling did not trigger within the demo window.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"
DURATION_SEC="${HPA_DEMO_DURATION_SEC:-90}"
RATE="${HPA_DEMO_RATE:-25}"
GATEWAY_URL="${GATEWAY_URL:-http://ticketing.localtest.me:8088}"

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

TRAFFIC_PID=""
cleanup() {
    set +e
    if [ -n "$TRAFFIC_PID" ]; then
        kill "$TRAFFIC_PID" >/dev/null 2>&1 || true
        wait "$TRAFFIC_PID" >/dev/null 2>&1 || true
    fi
    kubectl -n "$NAMESPACE" delete hpa inventory-service-demo --ignore-not-found >/dev/null 2>&1 || true
    kubectl -n "$NAMESPACE" scale deployment/inventory-service --replicas=2 >/dev/null 2>&1 || true
    kubectl -n "$NAMESPACE" rollout status deployment/inventory-service --timeout=180s >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

echo "=== [k8s-hpa-demo] Applying temporary HPA inventory-service-demo (min=2, max=4, CPU=50%) ==="
cat <<'EOF' | kubectl apply -f -
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: inventory-service-demo
  namespace: ticketing
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: inventory-service
  minReplicas: 2
  maxReplicas: 4
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 50
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies:
        - type: Pods
          value: 2
          periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300
EOF

TMP_OUT=$(mktemp -d "${TMPDIR:-/tmp}/ticketing-hpa-demo.XXXXXX")
python3 "${SCRIPT_DIR}/k8s-traffic.py" \
    --gateway-url "$GATEWAY_URL" \
    --duration "$DURATION_SEC" \
    --rate "$RATE" \
    --concurrency 12 \
    --out-dir "$TMP_OUT" >/tmp/k8s-hpa-demo-traffic.log 2>&1 &
TRAFFIC_PID=$!

echo "[k8s-hpa-demo] Driving traffic at ${RATE} req/s via ${GATEWAY_URL} for ${DURATION_SEC}s..."
elapsed=0
while [ "$elapsed" -lt "$DURATION_SEC" ]; do
    sleep 15
    elapsed=$((elapsed + 15))
    hpa_line=$(kubectl -n "$NAMESPACE" get hpa inventory-service-demo --no-headers 2>/dev/null || echo "n/a")
    top_lines=$(kubectl -n "$NAMESPACE" top pods -l app.kubernetes.io/name=inventory-service --no-headers 2>/dev/null | tr '\n' ';' || echo "metrics-unavailable")
    echo "[+${elapsed}s] HPA=(${hpa_line}) | PODS=(${top_lines})"
done

wait "$TRAFFIC_PID" || true
TRAFFIC_PID=""
rm -rf "$TMP_OUT"
echo "=== [k8s-hpa-demo] Done (cleaning up temporary HPA and restoring 2 replicas) ==="
