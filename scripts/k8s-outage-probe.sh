#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-outage-probe.sh — Reproduce & diagnose Kafka outage behavior in k8s
#
# Stops Kafka (scale statefulset kafka to 0, wait until pod is gone) for one or
# more durations (default: "15 60 150" seconds), restores Kafka, produces 20
# order.confirmed events to order.events, and prints per-pod restart counts,
# deltas, lastState, previous logs (tail 80) for any restarted pod, pod events,
# node pressure conditions, kubectl top, and notification-service metrics before/after.
# =============================================================================
set -euo pipefail

NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"
NOTIF_URL="${NOTIFICATION_BASE_URL:-http://127.0.0.1:8084}"
TOPIC="${NOTIFICATION_TOPIC:-order.events}"
KAFKA_GROUP="${NOTIFICATION_KAFKA_GROUP:-notification-service-order-cg}"
EVENTS_PER_CYCLE="${OUTAGE_EVENTS_COUNT:-20}"
FAIL_ON_RESTART="${FAIL_ON_RESTART:-0}"
OUTAGE_DURATIONS="${OUTAGE_DURATIONS:-15 60 150}"

if [ "$#" -gt 0 ]; then
    OUTAGE_DURATIONS="$*"
fi

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

TMP_DIR=""
# Always restore Kafka on exit or signal, preserving the original exit code
cleanup() {
    local rc=$?
    if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR" || true
    fi
    echo ""
    echo "[k8s-outage-probe] Cleanup trap: ensuring statefulset/kafka replicas=1..."
    kubectl -n "$NAMESPACE" scale statefulset kafka --replicas=1 >/dev/null 2>&1 || true
    exit "$rc"
}
trap cleanup EXIT INT TERM

snapshot_pods_json() {
    kubectl -n "$NAMESPACE" get pods -o json
}

print_metrics_summary() {
    local label="$1"
    local url="$2"
    echo "--- notification-service metrics (${label}) ---"
    local raw
    if raw=$(curl -fsS --connect-timeout 3 --max-time 5 "${url}/metrics" 2>/dev/null); then
        printf '%s\n' "$raw" | grep -E '^(notification_|ticketing_notifications_|process_resident_memory_bytes|go_memstats_)' | sort || true
    else
        echo "(failed to scrape ${url}/metrics)"
    fi
}

produce_order_confirmed_batch() {
    local count="$1"
    local batch_file
    batch_file=$(mktemp "${TMPDIR:-/tmp}/k8s-outage-events.XXXXXX")

    python3 - "$count" > "$batch_file" <<'PYEOF'
import datetime, json, sys, uuid

count = int(sys.argv[1])
now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
for _ in range(count):
    order_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())
    envelope = {
        "eventId": event_id,
        "eventType": "order.confirmed",
        "occurredAt": now,
        "correlationId": str(uuid.uuid4()),
        "schemaVersion": 1,
        "payload": {
            "orderId": order_id,
            "reservationId": order_id,
            "userId": str(uuid.uuid4()),
            "eventId": str(uuid.uuid4()),
            "paymentId": str(uuid.uuid4()),
            "seats": [
                {
                    "seatId": str(uuid.uuid4()),
                    "sectionCode": "FLOOR-A",
                    "rowLabel": "1",
                    "seatNumber": "101",
                    "priceCents": 15000,
                }
            ],
            "totalAmountCents": 15000,
            "currency": "USD",
            "confirmedAt": now,
        },
    }
    print(f"{order_id}:{json.dumps(envelope, separators=(',', ':'))}")
PYEOF

    echo "[k8s-outage-probe] Producing ${count} order.confirmed events to topic '${TOPIC}' via kafka-0..."
    kubectl -n "$NAMESPACE" exec -i kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server kafka:9092 \
        --topic "$TOPIC" \
        --property parse.key=true \
        --property key.separator=: < "$batch_file" >/dev/null
    rm -f "$batch_file"
}

wait_for_consumer_drain() {
    local max_wait="${1:-90}"
    local deadline=$(( $(date +%s) + max_wait ))
    echo "[k8s-outage-probe] Waiting up to ${max_wait}s for '${KAFKA_GROUP}' lag=0 and notification-service /ready=UP..."
    while true; do
        local ready_code="000"
        ready_code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 3 "${NOTIF_URL}/ready" || echo "000")
        local lag
        lag=$(kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server kafka:9092 \
            --group "$KAFKA_GROUP" \
            --describe 2>/dev/null | awk -v g="$KAFKA_GROUP" '$1 == g && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum+0}' || echo "999")
        local members
        members=$(kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server kafka:9092 \
            --group "$KAFKA_GROUP" \
            --describe 2>/dev/null | awk -v g="$KAFKA_GROUP" '$1 == g && $7 != "-" && $7 != "" {c++} END {print c+0}' || echo "0")

        if [ "$ready_code" = "200" ] && [ "${members:-0}" -ge 1 ] && [ "${lag:-999}" -eq 0 ]; then
            echo "[k8s-outage-probe] Consumer drained: /ready=${ready_code}, active_members=${members}, lag=${lag}"
            return 0
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "[WARN] Timed out after ${max_wait}s waiting for consumer drain (/ready=${ready_code}, active_members=${members}, lag=${lag})"
            return 1
        fi
        sleep 2
    done
}

inspect_pods_and_restarts() {
    local before_file="$1"
    local after_file="$2"
    local restarted_list_file="$3"

    python3 - "$before_file" "$after_file" "$restarted_list_file" <<'PYEOF'
import json, sys

with open(sys.argv[1]) as f:
    before = json.load(f)
with open(sys.argv[2]) as f:
    after = json.load(f)

before_map = {}
for item in before.get("items", []):
    name = item["metadata"]["name"]
    uid = item["metadata"]["uid"]
    c_restarts = {cs["name"]: cs.get("restartCount", 0) for cs in item.get("status", {}).get("containerStatuses", [])}
    ic_restarts = {cs["name"]: cs.get("restartCount", 0) for cs in item.get("status", {}).get("initContainerStatuses", [])}
    before_map[name] = {"uid": uid, "c": c_restarts, "ic": ic_restarts}

restarted_pods = []
print(f"{'POD':<42} {'PHASE':<10} {'RESTARTS(before->after)':<24} {'UID_CHANGED':<12} {'LAST_STATE'}")
print("-" * 130)

for item in after.get("items", []):
    name = item["metadata"]["name"]
    uid = item["metadata"]["uid"]
    phase = item.get("status", {}).get("phase", "Unknown")
    b = before_map.get(name)
    uid_changed = (b is None) or (b["uid"] != uid)

    c_statuses = item.get("status", {}).get("containerStatuses", [])
    total_after = sum(cs.get("restartCount", 0) for cs in c_statuses)
    total_before = sum(b["c"].values()) if b else 0

    last_states = []
    pod_restarted = False
    if b and not uid_changed and total_after > total_before:
        pod_restarted = True
    elif uid_changed and not name.startswith("kafka-"):
        # Note kafka-0 is intentionally deleted/recreated by statefulset scale 0->1
        pod_restarted = True

    for cs in c_statuses:
        cname = cs["name"]
        term = cs.get("lastState", {}).get("terminated")
        if term:
            ls = (f"{cname}:terminated(reason={term.get('reason','')}, exitCode={term.get('exitCode','')}, "
                  f"startedAt={term.get('startedAt','')}, finishedAt={term.get('finishedAt','')}, "
                  f"message={term.get('message','')!r})")
            last_states.append(ls)
        else:
            last_states.append(f"{cname}:none")

    if pod_restarted:
        restarted_pods.append(name)

    restarts_str = f"{total_before} -> {total_after} (delta={total_after - total_before:+d})"
    print(f"{name:<42} {phase:<10} {restarts_str:<24} {str(uid_changed):<12} {'; '.join(last_states)}")

with open(sys.argv[3], "w") as out:
    for p in restarted_pods:
        out.write(p + "\n")
PYEOF
}

print_node_conditions() {
    echo "--- Node Pressure Conditions ---"
    kubectl get nodes -o json | python3 -c '
import json, sys
data = json.load(sys.stdin)
for n in data.get("items", []):
    name = n["metadata"]["name"]
    conds = {c["type"]: c["status"] for c in n.get("status", {}).get("conditions", [])}
    alloc = n.get("status", {}).get("allocatable", {})
    cpu_alloc = alloc.get("cpu")
    mem_alloc = alloc.get("memory")
    print(f"  {name}: allocatable(cpu={cpu_alloc}, mem={mem_alloc}) | " +
          ", ".join(f"{k}={v}" for k, v in conds.items()))
'
}

ANY_UNEXPECTED_RESTART=0
TMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/k8s-outage-probe.XXXXXX")

echo "================================================================================"
echo "[k8s-outage-probe] Cluster: k3d-${CLUSTER_NAME}, Namespace: ${NAMESPACE}"
echo "[k8s-outage-probe] Durations (s): ${OUTAGE_DURATIONS} | Events per cycle: ${EVENTS_PER_CYCLE}"
echo "================================================================================"

echo "--- Initial Pod State ---"
kubectl -n "$NAMESPACE" get pods -o wide
print_node_conditions

for dur in $OUTAGE_DURATIONS; do
    echo ""
    echo "================================================================================"
    echo "=== OUTAGE CYCLE: Kafka stopped for ${dur}s ==="
    echo "================================================================================"

    BEFORE_JSON="${TMP_DIR}/pods_before_${dur}.json"
    AFTER_JSON="${TMP_DIR}/pods_after_${dur}.json"
    RESTARTED_LIST="${TMP_DIR}/restarted_${dur}.txt"

    snapshot_pods_json > "$BEFORE_JSON"
    print_metrics_summary "BEFORE ${dur}s outage" "$NOTIF_URL"

    echo ""
    echo "[k8s-outage-probe] Scaling statefulset/kafka to 0 (same as K8sBackend.stop)..."
    kubectl -n "$NAMESPACE" scale statefulset kafka --replicas=0

    # Wait until no pods exist for Kafka selector
    stop_deadline=$(( $(date +%s) + 60 ))
    while true; do
        kafka_pods=$(kubectl -n "$NAMESPACE" get pods -l app.kubernetes.io/name=kafka --no-headers 2>/dev/null || true)
        if [ -z "${kafka_pods// /}" ]; then
            break
        fi
        if [ "$(date +%s)" -ge "$stop_deadline" ]; then
            echo "[ERROR] Timed out waiting for kafka pod to terminate" >&2
            exit 1
        fi
        sleep 0.5
    done

    outage_start=$(date +%s)
    echo "[k8s-outage-probe] Kafka pod is gone at $(date -u +%Y-%m-%dT%H:%M:%SZ). Holding outage for ${dur}s..."
    while true; do
        now=$(date +%s)
        elapsed=$((now - outage_start))
        if [ "$elapsed" -ge "$dur" ]; then
            break
        fi
        sleep 1
    done

    echo "[k8s-outage-probe] Restoring statefulset/kafka replicas=1 at $(date -u +%Y-%m-%dT%H:%M:%SZ)..."
    kubectl -n "$NAMESPACE" scale statefulset kafka --replicas=1
    kubectl -n "$NAMESPACE" rollout status statefulset/kafka --timeout=180s

    # Wait until Kafka broker responds internally before producing
    broker_deadline=$(( $(date +%s) + 60 ))
    while ! kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; do
        if [ "$(date +%s)" -ge "$broker_deadline" ]; then
            echo "[ERROR] Kafka broker inside kafka-0 did not become responsive within 60s" >&2
            exit 1
        fi
        sleep 1
    done
    echo "[k8s-outage-probe] Kafka broker is ready."

    # Give notification-service up to 30s to reconnect/stabilize if needed, then produce 20 order.confirmed events
    # Actually produce immediately after Kafka returns, then wait for consumer drain!
    produce_order_confirmed_batch "$EVENTS_PER_CYCLE"
    wait_for_consumer_drain 90 || true

    snapshot_pods_json > "$AFTER_JSON"
    echo ""
    echo "--- Per-Pod Restart & lastState Summary (after ${dur}s outage) ---"
    inspect_pods_and_restarts "$BEFORE_JSON" "$AFTER_JSON" "$RESTARTED_LIST"

    if [ -s "$RESTARTED_LIST" ]; then
        ANY_UNEXPECTED_RESTART=1
        echo ""
        echo "--- Previous Logs (--previous --tail=80) for Restarted Pods ---"
        while IFS= read -r rpod; do
            [ -n "$rpod" ] || continue
            echo ">>> Pod: ${rpod} <<<"
            kubectl -n "$NAMESPACE" logs "$rpod" --all-containers=true --previous --tail=80 2>&1 || echo "(no previous logs available)"
            echo ">>> Current Logs (--tail=40) for Restarted Pod: ${rpod} <<<"
            kubectl -n "$NAMESPACE" logs "$rpod" --all-containers=true --tail=40 2>&1 || true
        done < "$RESTARTED_LIST"
    else
        echo ""
        echo "(No non-Kafka pod restarted during ${dur}s outage cycle.)"
    fi

    echo ""
    echo "--- Pod Events in namespace '${NAMESPACE}' (last 40) ---"
    kubectl -n "$NAMESPACE" get events --sort-by=.lastTimestamp 2>/dev/null | tail -n 40 || true

    echo ""
    print_node_conditions

    echo ""
    echo "--- Resource Usage (kubectl top) ---"
    if kubectl top nodes >/dev/null 2>&1; then
        kubectl top nodes
        echo ""
        kubectl -n "$NAMESPACE" top pods --containers=true || true
    else
        echo "(metrics-server metrics unavailable)"
    fi

    echo ""
    print_metrics_summary "AFTER ${dur}s outage + ${EVENTS_PER_CYCLE} events" "$NOTIF_URL"
done

echo ""
echo "================================================================================"
if [ "$ANY_UNEXPECTED_RESTART" -ne 0 ]; then
    echo "[k8s-outage-probe] RESULT: ONE OR MORE PODS RESTARTED DURING KAFKA OUTAGE"
    if [ "$FAIL_ON_RESTART" = "1" ]; then
        exit 1
    fi
else
    echo "[k8s-outage-probe] RESULT: ZERO UNEXPECTED POD RESTARTS ACROSS ALL DURATIONS (${OUTAGE_DURATIONS})"
fi
echo "================================================================================"
