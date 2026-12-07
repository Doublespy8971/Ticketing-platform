#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-rollout-test.sh — Steady Ingress load during rollouts & pod kills
# Drives continuous traffic through Traefik Ingress (http://ticketing.localtest.me:8088),
# executes graceful rollouts, graceful pod delete, SIGKILL delete, and single-replica
# gateway rollout, prints per-scenario stats & termination states, then runs k8s-audit.sh.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"
GATEWAY_URL="${GATEWAY_URL:-http://ticketing.localtest.me:8088}"
RATE="${ROLLOUT_TRAFFIC_RATE:-10}"
RESULTS_DIR="${1:-$(mktemp -d "${TMPDIR:-/tmp}/ticketing-k8s-rollout.XXXXXX")}"
mkdir -p "$RESULTS_DIR"

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

READY_FILE="${RESULTS_DIR}/traffic.ready"
STOP_FILE="${RESULTS_DIR}/traffic.stop"
SCENARIO_FILE="${RESULTS_DIR}/scenarios.jsonl"
: > "$SCENARIO_FILE"

TRAFFIC_PID=""
WATCH_PID=""
cleanup() {
    set +e
    touch "$STOP_FILE"
    if [ -n "$WATCH_PID" ]; then
        kill "$WATCH_PID" >/dev/null 2>&1 || true
        wait "$WATCH_PID" >/dev/null 2>&1 || true
    fi
    if [ -n "$TRAFFIC_PID" ]; then
        wait "$TRAFFIC_PID" >/dev/null 2>&1 || true
    fi
    for dep in gateway-service inventory-service order-service payment-service notification-service; do
        kubectl -n "$NAMESPACE" rollout status "deployment/${dep}" --timeout=120s >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT INT TERM

# Capture DLT baseline before traffic
: > "${RESULTS_DIR}/dlt-before.txt"
DLT_TOPICS=$(kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka.ticketing.svc.cluster.local:9092 --list 2>/dev/null | grep -- '-dlt$' | sort || true)
while IFS= read -r topic; do
    [ -z "$topic" ] && continue
    kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka.ticketing.svc.cluster.local:9092 --topic "$topic" --time -1 2>/dev/null | sort >> "${RESULTS_DIR}/dlt-before.txt"
done <<< "$DLT_TOPICS"

echo "=== [k8s-rollout-test] Starting Ingress traffic generator (${GATEWAY_URL}, rate=${RATE} req/s) ==="
python3 "${SCRIPT_DIR}/k8s-traffic.py" \
    --gateway-url "$GATEWAY_URL" \
    --rate "$RATE" \
    --concurrency 8 \
    --out-dir "$RESULTS_DIR" \
    --ready-file "$READY_FILE" \
    --stop-file "$STOP_FILE" > "${RESULTS_DIR}/traffic.log" 2>&1 &
TRAFFIC_PID=$!

for _ in $(seq 1 60); do
    if [ -f "$READY_FILE" ]; then
        break
    fi
    if ! kill -0 "$TRAFFIC_PID" >/dev/null 2>&1; then
        echo "[ERROR] Traffic generator exited early:" >&2
        cat "${RESULTS_DIR}/traffic.log" >&2 || true
        exit 1
    fi
    sleep 1
done
if [ ! -f "$READY_FILE" ]; then
    echo "[ERROR] Timed out waiting for traffic generator to seed event." >&2
    exit 1
fi
sleep 3

ts_epoch() {
    python3 -c 'import time; print(f"{time.time():.3f}")'
}

watch_pod_termination() {
    local pod="$1" outfile="$2"
    kubectl -n "$NAMESPACE" get pod "$pod" -w -o json > "$outfile" 2>/dev/null || true
}

extract_termination_info() {
    local watch_json="$1" force_mode="${2:-0}"
    python3 - "$watch_json" "$force_mode" <<'PYEOF'
import json, sys

path, force_mode = sys.argv[1], sys.argv[2] == "1"
raw = ""
try:
    raw = open(path).read()
except Exception:
    pass

dec = json.JSONDecoder()
idx = 0
last_term = None
last_phase = None
while idx < len(raw):
    while idx < len(raw) and raw[idx].isspace():
        idx += 1
    if idx >= len(raw):
        break
    try:
        obj, end = dec.raw_decode(raw, idx)
        idx = end
    except Exception:
        break
    st = obj.get("status", {})
    last_phase = st.get("phase", last_phase)
    for cs in st.get("containerStatuses", []):
        for key in ("state", "lastState"):
            term = cs.get(key, {}).get("terminated")
            if term:
                last_term = term

if last_term:
    reason = last_term.get("reason", "Terminated")
    exit_code = last_term.get("exitCode", "?")
    print(f"{reason} (exitCode={exit_code})")
elif force_mode:
    print("ForceDeleted grace=0 (API deleted immediately; SIGKILL)")
else:
    print(f"Deleted (lastPhase={last_phase or 'Terminating'}; watch closed before terminated status)")
PYEOF
}

run_rollout_action() {
    local scenario_id="$1" desc="$2" dep="$3"
    local old_pod watch_file t0 t1 term_info
    old_pod=$(kubectl -n "$NAMESPACE" get pod -l "app.kubernetes.io/name=${dep}" -o jsonpath='{.items[0].metadata.name}')
    watch_file="${RESULTS_DIR}/watch_${scenario_id}.json"
    : > "$watch_file"
    watch_pod_termination "$old_pod" "$watch_file" &
    WATCH_PID=$!
    sleep 1

    t0=$(ts_epoch)
    echo "[${scenario_id}] Starting: ${desc} (sample old pod=${old_pod})..."
    kubectl -n "$NAMESPACE" rollout restart "deployment/${dep}" >/dev/null
    kubectl -n "$NAMESPACE" rollout status "deployment/${dep}" --timeout=180s
    t1=$(ts_epoch)

    sleep 1
    kill "$WATCH_PID" >/dev/null 2>&1 || true
    wait "$WATCH_PID" >/dev/null 2>&1 || true
    WATCH_PID=""

    term_info=$(extract_termination_info "$watch_file" "0")
    python3 -c 'import json,sys; print(json.dumps({"id":sys.argv[1],"desc":sys.argv[2],"target":sys.argv[3],"t0":float(sys.argv[4]),"t1":float(sys.argv[5]),"termination":sys.argv[6]}))' \
        "$scenario_id" "$desc" "$old_pod" "$t0" "$t1" "$term_info" >> "$SCENARIO_FILE"
    sleep 3
}

run_delete_action() {
    local scenario_id="$1" desc="$2" dep="$3" force="$4"
    local target_pod watch_file t0 t1 term_info
    target_pod=$(kubectl -n "$NAMESPACE" get pod -l "app.kubernetes.io/name=${dep}" -o jsonpath='{.items[0].metadata.name}')
    watch_file="${RESULTS_DIR}/watch_${scenario_id}.json"
    : > "$watch_file"
    watch_pod_termination "$target_pod" "$watch_file" &
    WATCH_PID=$!
    sleep 1

    t0=$(ts_epoch)
    echo "[${scenario_id}] Starting: ${desc} (pod=${target_pod})..."
    if [ "$force" = "1" ]; then
        kubectl -n "$NAMESPACE" delete pod "$target_pod" --grace-period=0 --force >/dev/null
    else
        kubectl -n "$NAMESPACE" delete pod "$target_pod" >/dev/null
    fi
    kubectl -n "$NAMESPACE" rollout status "deployment/${dep}" --timeout=180s
    t1=$(ts_epoch)

    sleep 1
    kill "$WATCH_PID" >/dev/null 2>&1 || true
    wait "$WATCH_PID" >/dev/null 2>&1 || true
    WATCH_PID=""

    term_info=$(extract_termination_info "$watch_file" "$force")
    python3 -c 'import json,sys; print(json.dumps({"id":sys.argv[1],"desc":sys.argv[2],"target":sys.argv[3],"t0":float(sys.argv[4]),"t1":float(sys.argv[5]),"termination":sys.argv[6]}))' \
        "$scenario_id" "$desc" "$target_pod" "$t0" "$t1" "$term_info" >> "$SCENARIO_FILE"
    sleep 3
}

echo ""
echo "=== [k8s-rollout-test] Executing Scenarios (a)-(d) ==="
# (a) rollout restart of gateway, inventory, order, payment one after another
run_rollout_action "a-inv" "Rollout restart inventory-service (2 replicas)" "inventory-service"
run_rollout_action "a-ord" "Rollout restart order-service (1 replica)"     "order-service"
run_rollout_action "a-pay" "Rollout restart payment-service (2 replicas)"   "payment-service"
run_rollout_action "a-gw"  "Rollout restart gateway-service (1 replica)"    "gateway-service"

# (b) delete one inventory-service pod gracefully
run_delete_action  "b-inv-del"  "Graceful pod delete inventory-service (2 replicas)" "inventory-service" "0"

# (c) force delete one payment-service pod with grace period 0
run_delete_action  "c-pay-kill" "Force pod delete payment-service (grace=0)"        "payment-service" "1"

# (d) rollout restart single-replica gateway
run_rollout_action "d-gw"  "Rollout restart single-replica gateway-service" "gateway-service"

# Allow brief post-disruption steady traffic before stopping
sleep 5
touch "$STOP_FILE"
wait "$TRAFFIC_PID"
TRAFFIC_PID=""

echo ""
echo "=== [k8s-rollout-test] Per-Scenario Traffic & Termination Report ==="
python3 - "$SCENARIO_FILE" "${RESULTS_DIR}/requests.jsonl" <<'PYEOF'
import json, sys

scenarios = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
records = [json.loads(line) for line in open(sys.argv[2]) if line.strip()]

def summarize(recs):
    total = len(recs)
    hist = {}
    s5xx = 0
    trans = 0
    s429 = 0
    lats = []
    err_ts = []
    for r in recs:
        st = r["status"]
        hist[st] = hist.get(st, 0) + 1
        lats.append(r["latency_ms"])
        is_err = False
        if r.get("transport_error") or st == 0:
            trans += 1
            is_err = True
        elif 500 <= st < 600:
            s5xx += 1
            is_err = True
        elif st == 429:
            s429 += 1
        if is_err:
            err_ts.append(r["ts"])
    max_lat = max(lats) if lats else 0.0
    lats_sorted = sorted(lats)
    p95 = lats_sorted[min(len(lats_sorted)-1, int(len(lats_sorted)*0.95))] if lats_sorted else 0.0
    err_win = (max(err_ts) - min(err_ts)) if len(err_ts) >= 2 else (0.1 if len(err_ts) == 1 else 0.0)
    hist_str = ", ".join(f"{k}:{v}" for k, v in sorted(hist.items()))
    return total, hist_str, s5xx, trans, s429, max_lat, p95, err_win

print(f"{'Scenario':<11} | {'Reqs':>5} | {'5xx':>4} | {'Trans':>5} | {'429':>4} | {'p95ms':>7} | {'Maxms':>7} | {'ErrWin':>6} | {'Status Histogram':<28} | Pod Termination")
print("-" * 145)
for sc in scenarios:
    sub = [r for r in records if sc["t0"] <= r["ts"] <= sc["t1"]]
    total, hist_str, s5xx, trans, s429, max_lat, p95, err_win = summarize(sub)
    print(f"{sc['id']:<11} | {total:>5} | {s5xx:>4} | {trans:>5} | {s429:>4} | {p95:>7.1f} | {max_lat:>7.1f} | {err_win:>5.1f}s | {hist_str:<28} | {sc['termination']}")

print("-" * 145)
tot, h_all, s5_all, tr_all, s429_all, mx_all, p95_all, ew_all = summarize(records)
print(f"{'OVERALL':<11} | {tot:>5} | {s5_all:>4} | {tr_all:>5} | {s429_all:>4} | {p95_all:>7.1f} | {mx_all:>7.1f} | {ew_all:>5.1f}s | {h_all:<28} | results_dir={sys.argv[2]}")
PYEOF

echo ""
echo "=== [k8s-rollout-test] Running Independent Kubernetes Invariant Audit (A1-A6) ==="
bash "${SCRIPT_DIR}/k8s-audit.sh" "$RESULTS_DIR"
