#!/usr/bin/env bash
# =============================================================================
# scripts/k8s-audit.sh — Kubernetes post-run data & messaging invariant audit
# Executes psql in postgres-{inventory,order,payment}-0 and Kafka CLI tools in
# kafka-0 via kubectl exec (never docker exec). Evaluates A1..A6.
# =============================================================================
set -euo pipefail

RESULTS_DIR="${1:-}"
if [ -z "$RESULTS_DIR" ] || [ ! -d "$RESULTS_DIR" ]; then
    echo "Usage: $0 <results_dir>" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"

if [ -z "${POSTGRES_USER:-}" ] && [ -f "${REPO_ROOT}/infra/.env" ]; then
    POSTGRES_USER=$(grep -E '^POSTGRES_USER=' "${REPO_ROOT}/infra/.env" | head -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'")
fi
POSTGRES_USER="${POSTGRES_USER:-ticketing}"

INVENTORY_POD="${INVENTORY_POD:-postgres-inventory-0}"
INVENTORY_DB="${INVENTORY_DB:-inventory_db}"
ORDER_POD="${ORDER_POD:-postgres-order-0}"
ORDER_DB="${ORDER_DB:-order_db}"
PAYMENT_POD="${PAYMENT_POD:-postgres-payment-0}"
PAYMENT_DB="${PAYMENT_DB:-payment_db}"
KAFKA_POD="${KAFKA_POD:-kafka-0}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka.ticketing.svc.cluster.local:9092}"
QUIESCENCE_TIMEOUT_SEC="${QUIESCENCE_TIMEOUT_SEC:-120}"
A3_POLL_TIMEOUT_SEC="${A3_POLL_TIMEOUT_SEC:-60}"
A3_STUCK_AGE_SEC="${A3_STUCK_AGE_SEC:-30}"

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null 2>&1 || true

psql_query() {
    local pod="$1" db="$2" sql="$3"
    kubectl -n "$NAMESPACE" exec "$pod" -- psql -U "$POSTGRES_USER" -d "$db" -t -A -c "$sql" | tr -d '\r'
}

compute_kafka_lag() {
    local raw
    raw=$(kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -- /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --all-groups 2>/dev/null || true)
    python3 - "$raw" <<'PYEOF'
import sys
raw = sys.argv[1]
total_lag = 0
non_zero = {}
for line in raw.splitlines():
    parts = line.split()
    if len(parts) < 6:
        continue
    if parts[0] == "GROUP" or parts[0].startswith("Consumer"):
        continue
    group, topic, part, curr_off, end_off, lag_str = parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]
    try:
        int(part)
    except ValueError:
        continue
    eff_lag = 0
    if lag_str.isdigit():
        eff_lag = int(lag_str)
    elif lag_str == "-":
        if end_off.isdigit() and int(end_off) > 0:
            eff_lag = int(end_off)
    if eff_lag > 0:
        total_lag += eff_lag
        key = f"{group}:{topic}"
        non_zero[key] = non_zero.get(key, 0) + eff_lag
details = ", ".join(f"{k}={v}" for k, v in sorted(non_zero.items())) if non_zero else "all zero"
print(f"{total_lag}|{details}")
PYEOF
}

capture_dlt_after() {
    local outfile="$1"
    : > "$outfile"
    local dlt_topics
    dlt_topics=$(kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -- /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP" --list 2>/dev/null | grep -- '-dlt$' | sort || true)
    while IFS= read -r topic; do
        [ -z "$topic" ] && continue
        kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -- /opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$topic" --time -1 2>/dev/null | sort >> "$outfile"
    done <<< "$dlt_topics"
}

echo "=== Kubernetes Post-Run Audit (${RESULTS_DIR}) ==="
echo "Waiting up to ${QUIESCENCE_TIMEOUT_SEC}s for quiescence (outbox published + consumer lag == 0)..."

QUIESCENCE_OK=0
QUIESCENCE_START=$(date +%s)
QUIESCENCE_DETAIL=""

while true; do
    INV_UNPUB=$(psql_query "$INVENTORY_POD" "$INVENTORY_DB" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL;")
    ORD_UNPUB=$(psql_query "$ORDER_POD" "$ORDER_DB" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL;")
    PAY_UNPUB=$(psql_query "$PAYMENT_POD" "$PAYMENT_DB" "SELECT count(*) FROM outbox_events WHERE published_at IS NULL;")
    LAG_INFO=$(compute_kafka_lag)
    TOTAL_LAG="${LAG_INFO%%|*}"
    LAG_DETAIL="${LAG_INFO#*|}"

    ELAPSED=$(( $(date +%s) - QUIESCENCE_START ))
    if [ "$INV_UNPUB" = "0" ] && [ "$ORD_UNPUB" = "0" ] && [ "$PAY_UNPUB" = "0" ] && [ "$TOTAL_LAG" = "0" ]; then
        QUIESCENCE_OK=1
        QUIESCENCE_DETAIL="Quiesced in ${ELAPSED}s (outbox unpublished: 0/0/0, kafka lag: 0)"
        echo "[OK] ${QUIESCENCE_DETAIL}"
        break
    fi

    if [ "$ELAPSED" -ge "$QUIESCENCE_TIMEOUT_SEC" ]; then
        QUIESCENCE_OK=0
        QUIESCENCE_DETAIL="Timed out after ${ELAPSED}s (outbox unpublished inv=${INV_UNPUB} ord=${ORD_UNPUB} pay=${PAY_UNPUB}; kafka lag=${TOTAL_LAG} [${LAG_DETAIL}])"
        echo "[FAIL] Quiescence: ${QUIESCENCE_DETAIL}"
        break
    fi

    echo "  [${ELAPSED}s/${QUIESCENCE_TIMEOUT_SEC}s] waiting: outbox unpub inv=${INV_UNPUB} ord=${ORD_UNPUB} pay=${PAY_UNPUB}, kafka_lag=${TOTAL_LAG} (${LAG_DETAIL})"
    sleep 2
done

A1_DUP_ACTIVE=$(psql_query "$INVENTORY_POD" "$INVENTORY_DB" \
    "SELECT count(*) FROM (SELECT seat_id FROM reservation_items WHERE status IN ('HELD', 'CONFIRMED') GROUP BY seat_id HAVING count(*) > 1) t;")

A2_SOLD_SEATS=$(psql_query "$INVENTORY_POD" "$INVENTORY_DB" "SELECT count(*) FROM seats WHERE status = 'SOLD';")
A2_TOTAL_SEATS=$(psql_query "$INVENTORY_POD" "$INVENTORY_DB" "SELECT count(*) FROM seats;")
A2_CONFIRMED_RES_ITEMS=$(psql_query "$INVENTORY_POD" "$INVENTORY_DB" "SELECT count(*) FROM reservation_items WHERE status = 'CONFIRMED';")
A2_CONFIRMED_ORD_ITEMS=$(psql_query "$ORDER_POD" "$ORDER_DB" \
    "SELECT count(*) FROM order_items oi JOIN orders o ON o.order_id = oi.order_id WHERE o.status = 'CONFIRMED';")

A3_RESULT_JSON=$(mktemp)
TMP_PAY_SUCC=$(mktemp)
TMP_ORD_CANC=$(mktemp)
trap 'rm -f "$A3_RESULT_JSON" "$TMP_PAY_SUCC" "$TMP_ORD_CANC"' EXIT

python3 - "$NAMESPACE" "$POSTGRES_USER" \
    "$INVENTORY_POD" "$INVENTORY_DB" \
    "$ORDER_POD" "$ORDER_DB" \
    "$PAYMENT_POD" "$PAYMENT_DB" \
    "$A3_POLL_TIMEOUT_SEC" "$A3_STUCK_AGE_SEC" "$A3_RESULT_JSON" <<'PYEOF'
import json, subprocess, sys, time

(
    ns, pg_user,
    inv_p, inv_db,
    ord_p, ord_db,
    pay_p, pay_db,
    timeout_s, stuck_age_s, out_path,
) = sys.argv[1:]
timeout_s = int(timeout_s)
stuck_age_s = float(stuck_age_s)

dbs = [
    ("inventory_db", inv_p, inv_db),
    ("order_db", ord_p, ord_db),
    ("payment_db", pay_p, pay_db),
]

sql = (
    "SELECT event_type || '|' || ROUND(EXTRACT(EPOCH FROM (NOW() - created_at))::numeric, 2) "
    "FROM outbox_events WHERE published_at IS NULL ORDER BY created_at ASC;"
)

def query_unpub(pod, db):
    out = subprocess.check_output(
        ["kubectl", "-n", ns, "exec", pod, "--", "psql", "-U", pg_user, "-d", db, "-t", "-A", "-c", sql],
        stderr=subprocess.DEVNULL,
    ).decode("utf-8", errors="replace").strip()
    rows = []
    for line in out.splitlines():
        line = line.strip()
        if not line or "|" not in line:
            continue
        etype, age_str = line.rsplit("|", 1)
        try:
            age = float(age_str)
        except ValueError:
            age = 0.0
        rows.append({"event_type": etype, "age_s": age})
    return rows

start = time.monotonic()
zero_observed = False
zero_observed_at_s = None
polls = 0
stuck_rows = []
last_unpub = []

while True:
    polls += 1
    current_unpub = []
    for label, pod, db in dbs:
        for r in query_unpub(pod, db):
            entry = {"database": label, "event_type": r["event_type"], "age_s": r["age_s"]}
            current_unpub.append(entry)
            if r["age_s"] > stuck_age_s:
                stuck_rows.append(entry)
    last_unpub = current_unpub
    if len(current_unpub) == 0:
        zero_observed = True
        zero_observed_at_s = round(time.monotonic() - start, 1)
        break
    if stuck_rows or (time.monotonic() - start) >= timeout_s:
        break
    time.sleep(1.0)

passed = zero_observed and len(stuck_rows) == 0
if passed:
    condition = f"PASS_ZERO_OBSERVED_NO_STUCK_ROWS (zero observed at poll #{polls} / {zero_observed_at_s}s; 0 rows > {stuck_age_s:.0f}s)"
elif stuck_rows:
    sample = "; ".join(f"{r['database']}:{r['event_type']} (age={r['age_s']:.1f}s)" for r in stuck_rows[:10])
    condition = f"FAIL_STUCK_ROWS_OLDER_THAN_{stuck_age_s:.0f}S ({len(stuck_rows)} stuck row(s): {sample})"
else:
    sample = "; ".join(f"{r['database']}:{r['event_type']} (age={r['age_s']:.1f}s)" for r in last_unpub[:10])
    condition = f"FAIL_ZERO_NOT_OBSERVED_WITHIN_{timeout_s}S ({len(last_unpub)} unpublished remaining: {sample})"

with open(out_path, "w") as f:
    json.dump({"passed": passed, "condition": condition}, f)
PYEOF

A4_DUP_PAYMENTS=$(psql_query "$PAYMENT_POD" "$PAYMENT_DB" \
    "SELECT count(*) FROM (SELECT order_id FROM payments GROUP BY order_id HAVING count(*) > 1) t;")
psql_query "$PAYMENT_POD" "$PAYMENT_DB" "SELECT order_id FROM payments WHERE status = 'SUCCEEDED';" > "$TMP_PAY_SUCC"
psql_query "$ORDER_POD" "$ORDER_DB" "SELECT order_id FROM orders WHERE status LIKE 'CANCELLED_%';" > "$TMP_ORD_CANC"

A5_LAG_INFO=$(compute_kafka_lag)
A5_TOTAL_LAG="${A5_LAG_INFO%%|*}"
A5_LAG_DETAIL="${A5_LAG_INFO#*|}"

capture_dlt_after "${RESULTS_DIR}/dlt-after.txt"

python3 - "$RESULTS_DIR" \
    "$QUIESCENCE_OK" "$QUIESCENCE_DETAIL" \
    "$A1_DUP_ACTIVE" \
    "$A2_SOLD_SEATS" "$A2_TOTAL_SEATS" "$A2_CONFIRMED_RES_ITEMS" "$A2_CONFIRMED_ORD_ITEMS" \
    "$A3_RESULT_JSON" \
    "$A4_DUP_PAYMENTS" "$TMP_PAY_SUCC" "$TMP_ORD_CANC" \
    "$A5_TOTAL_LAG" "$A5_LAG_DETAIL" <<'PYEOF'
import json, os, sys

(
    results_dir,
    quiescence_ok_s, quiescence_detail,
    a1_dup_s,
    a2_sold_s, a2_total_s, a2_conf_res_s, a2_conf_ord_s,
    a3_result_json_path,
    a4_dup_pay_s, tmp_pay_succ, tmp_ord_canc,
    a5_lag_s, a5_lag_detail,
) = sys.argv[1:]

quiescence_ok = quiescence_ok_s == "1"
items = []

def add_item(code, name, passed, detail):
    items.append({"id": code, "name": name, "status": "PASS" if passed else "FAIL", "detail": detail})

# A1
a1_dup = int(a1_dup_s)
add_item("A1", "No seat has more than one active reservation item", a1_dup == 0,
         f"seats_with_multiple_active_items={a1_dup}")

# A2
a2_sold, a2_total, a2_conf_res, a2_conf_ord = int(a2_sold_s), int(a2_total_s), int(a2_conf_res_s), int(a2_conf_ord_s)
add_item("A2", "SOLD seats equal CONFIRMED reservation items and CONFIRMED order items",
         (a2_sold == a2_conf_res == a2_conf_ord) and (a2_sold <= a2_total),
         f"sold_seats={a2_sold}, confirmed_res_items={a2_conf_res}, confirmed_order_items={a2_conf_ord}, total_seats={a2_total}")

# A3
with open(a3_result_json_path) as f:
    a3_info = json.load(f)
add_item("A3", "Unpublished outbox rows reach 0 within 60s and none > 30s",
         bool(a3_info.get("passed", False)), a3_info.get("condition", "unknown"))

# A4
a4_dup_pay = int(a4_dup_pay_s)
with open(tmp_pay_succ) as f:
    succ_orders = {line.strip() for line in f if line.strip()}
with open(tmp_ord_canc) as f:
    canc_orders = {line.strip() for line in f if line.strip()}
bad_succ_canc = sorted(succ_orders & canc_orders)
add_item("A4", "No SUCCEEDED payment on CANCELLED_* order & <=1 payment per order",
         a4_dup_pay == 0 and len(bad_succ_canc) == 0,
         f"duplicate_order_payments={a4_dup_pay}, succeeded_payment_on_cancelled_order={len(bad_succ_canc)}")

# A5
a5_lag = int(a5_lag_s)
add_item("A5", "All Kafka consumer group lags are zero", a5_lag == 0,
         f"total_lag={a5_lag} ({a5_lag_detail})")

# A6
def parse_dlt_file(path):
    res = {}
    if not os.path.isfile(path):
        return None
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or ":" not in line:
                continue
            parts = line.rsplit(":", 2)
            if len(parts) == 3:
                res[f"{parts[0]}:{parts[1]}"] = int(parts[2])
    return res

dlt_before = parse_dlt_file(os.path.join(results_dir, "dlt-before.txt"))
dlt_after = parse_dlt_file(os.path.join(results_dir, "dlt-after.txt"))
if dlt_before is None or dlt_after is None:
    add_item("A6", "Dead-letter end offsets unchanged during test", False, "Missing dlt-before.txt or dlt-after.txt")
else:
    grown = [f"{k}:{dlt_before.get(k,0)}->{v}" for k, v in sorted(dlt_after.items()) if v > dlt_before.get(k, 0)]
    add_item("A6", "Dead-letter end offsets unchanged during test", len(grown) == 0,
             "0 growth across all DLT partitions" if not grown else f"DLT growth detected: {', '.join(grown)}")

overall_pass = quiescence_ok and all(it["status"] == "PASS" for it in items)
audit_obj = {
    "overall": "PASS" if overall_pass else "FAIL",
    "quiescence": {"status": "PASS" if quiescence_ok else "FAIL", "detail": quiescence_detail},
    "items": items,
}
with open(os.path.join(results_dir, "audit.json"), "w") as f:
    json.dump(audit_obj, f, indent=2)

lines = [f"Quiescence: {audit_obj['quiescence']['status']} - {quiescence_detail}", ""]
lines.append(f"{'ID':<4} | {'Status':<6} | {'Invariant':<66} | Details")
lines.append("-" * 125)
for it in items:
    lines.append(f"{it['id']:<4} | {it['status']:<6} | {it['name']:<66} | {it['detail']}")
lines.append("-" * 125)
lines.append(f"OVERALL K8S AUDIT: {audit_obj['overall']}")

report_txt = "\n".join(lines) + "\n"
with open(os.path.join(results_dir, "audit.txt"), "w") as f:
    f.write(report_txt)
print(report_txt)
sys.exit(0 if overall_pass else 1)
PYEOF
