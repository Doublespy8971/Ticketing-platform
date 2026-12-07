#!/usr/bin/env bash
# =============================================================================
# scripts/test-k8s-audit.sh — Self-test for scripts/k8s-audit.sh
# Clones schemas to isolated scratch DBs in Kubernetes Postgres pods via kubectl
# exec and proves:
#   1) Clean consistent state -> PASS (all A1..A6 PASS)
#   2) Hand-made A1 duplicate active reservation_item corruption -> FAIL (A1=FAIL)
# Always drops scratch DBs and temporary directory on exit.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="${K8S_NAMESPACE:-ticketing}"
CLUSTER_NAME="${K3D_CLUSTER_NAME:-ticketing}"

if [ -z "${POSTGRES_USER:-}" ] && [ -f "${REPO_ROOT}/infra/.env" ]; then
    POSTGRES_USER=$(grep -E '^POSTGRES_USER=' "${REPO_ROOT}/infra/.env" | head -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'")
fi
POSTGRES_USER="${POSTGRES_USER:-ticketing}"

SUFFIX="k8s_audit_test_$$"
SCRATCH_INV="inv_${SUFFIX}"
SCRATCH_ORD="ord_${SUFFIX}"
SCRATCH_PAY="pay_${SUFFIX}"
TMP_RESULTS=$(mktemp -d "${TMPDIR:-/tmp}/k8s-audit-selftest.XXXXXX")

kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null 2>&1 || true

cleanup() {
    set +e
    kubectl -n "$NAMESPACE" exec postgres-inventory-0 -- psql -U "$POSTGRES_USER" -d postgres -c "DROP DATABASE IF EXISTS ${SCRATCH_INV};" >/dev/null 2>&1 || true
    kubectl -n "$NAMESPACE" exec postgres-order-0 -- psql -U "$POSTGRES_USER" -d postgres -c "DROP DATABASE IF EXISTS ${SCRATCH_ORD};" >/dev/null 2>&1 || true
    kubectl -n "$NAMESPACE" exec postgres-payment-0 -- psql -U "$POSTGRES_USER" -d postgres -c "DROP DATABASE IF EXISTS ${SCRATCH_PAY};" >/dev/null 2>&1 || true
    rm -rf "$TMP_RESULTS"
}
trap cleanup EXIT INT TERM

echo "=== Self-testing scripts/k8s-audit.sh ==="

clone_schema() {
    local pod="$1" src_db="$2" dst_db="$3"
    kubectl -n "$NAMESPACE" exec "$pod" -- psql -U "$POSTGRES_USER" -d postgres -c "DROP DATABASE IF EXISTS ${dst_db};" >/dev/null
    kubectl -n "$NAMESPACE" exec "$pod" -- psql -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE ${dst_db};" >/dev/null
    kubectl -n "$NAMESPACE" exec "$pod" -- sh -c "pg_dump -U '${POSTGRES_USER}' --schema-only '${src_db}' | psql -U '${POSTGRES_USER}' -d '${dst_db}'" >/dev/null
}

clone_schema postgres-inventory-0 inventory_db "$SCRATCH_INV"
clone_schema postgres-order-0 order_db "$SCRATCH_ORD"
clone_schema postgres-payment-0 payment_db "$SCRATCH_PAY"

# Capture baseline DLT end offsets from kafka-0
: > "${TMP_RESULTS}/dlt-before.txt"
DLT_TOPICS=$(kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka.ticketing.svc.cluster.local:9092 --list 2>/dev/null | grep -- '-dlt$' | sort || true)
while IFS= read -r topic; do
    [ -z "$topic" ] && continue
    kubectl -n "$NAMESPACE" exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka.ticketing.svc.cluster.local:9092 --topic "$topic" --time -1 2>/dev/null | sort >> "${TMP_RESULTS}/dlt-before.txt"
done <<< "$DLT_TOPICS"

EV_ID="11111111-1111-4111-8111-111111111111"
SEAT_ID="22222222-2222-4222-8222-222222222201"
RES_ID1="33333333-3333-4333-8333-333333333301"
RES_ID2="33333333-3333-4333-8333-333333333302"

kubectl -n "$NAMESPACE" exec -i postgres-inventory-0 -- psql -U "$POSTGRES_USER" -d "$SCRATCH_INV" -v ON_ERROR_STOP=1 <<SQL >/dev/null
INSERT INTO events (event_id, name, venue_name, event_time, drop_time, status)
VALUES ('${EV_ID}', 'k8s-audit-selftest', 'Test Arena', NOW() + INTERVAL '1 day', NOW() - INTERVAL '1 hour', 'ON_SALE');
INSERT INTO seats (seat_id, event_id, section_code, row_label, seat_number, price_cents, status)
VALUES ('${SEAT_ID}', '${EV_ID}', 'S00', 'R01', '01', 10000, 'SOLD');
INSERT INTO reservations (reservation_id, event_id, user_id, status, total_amount_cents, expires_at, confirmed_at)
VALUES ('${RES_ID1}', '${EV_ID}', '44444444-4444-4444-8444-444444444401', 'CONFIRMED', 10000, NOW() + INTERVAL '10 minutes', NOW());
INSERT INTO reservation_items (reservation_item_id, reservation_id, event_id, seat_id, section_code, row_label, seat_number, price_cents, status)
VALUES ('66666666-6666-4666-8666-666666666601', '${RES_ID1}', '${EV_ID}', '${SEAT_ID}', 'S00', 'R01', '01', 10000, 'CONFIRMED');
SQL

kubectl -n "$NAMESPACE" exec -i postgres-order-0 -- psql -U "$POSTGRES_USER" -d "$SCRATCH_ORD" -v ON_ERROR_STOP=1 <<SQL >/dev/null
INSERT INTO orders (order_id, reservation_id, user_id, event_id, status, total_amount_cents, reserved_at, expires_at, confirmed_at)
VALUES ('${RES_ID1}', '${RES_ID1}', '44444444-4444-4444-8444-444444444401', '${EV_ID}', 'CONFIRMED', 10000, NOW(), NOW() + INTERVAL '10 minutes', NOW());
INSERT INTO order_items (order_item_id, order_id, seat_id, section_code, row_label, seat_number, price_cents)
VALUES ('77777777-7777-4777-8777-777777777701', '${RES_ID1}', '${SEAT_ID}', 'S00', 'R01', '01', 10000);
SQL

kubectl -n "$NAMESPACE" exec -i postgres-payment-0 -- psql -U "$POSTGRES_USER" -d "$SCRATCH_PAY" -v ON_ERROR_STOP=1 <<SQL >/dev/null
INSERT INTO payments (payment_id, order_id, reservation_id, user_id, amount_cents, payment_method_token, status, paid_at)
VALUES ('55555555-5555-4555-8555-555555555501', '${RES_ID1}', '${RES_ID1}', '44444444-4444-4444-8444-444444444401', 10000, 'tok_success', 'SUCCEEDED', NOW());
SQL

echo "--- Case 1: Clean scratch database state must PASS ---"
INVENTORY_DB="$SCRATCH_INV" ORDER_DB="$SCRATCH_ORD" PAYMENT_DB="$SCRATCH_PAY" \
    QUIESCENCE_TIMEOUT_SEC=30 A3_POLL_TIMEOUT_SEC=10 \
    bash "${SCRIPT_DIR}/k8s-audit.sh" "$TMP_RESULTS"

echo "--- Case 2: Hand-made A1 corruption (duplicate active reservation_item on same seat) must FAIL ---"
kubectl -n "$NAMESPACE" exec -i postgres-inventory-0 -- psql -U "$POSTGRES_USER" -d "$SCRATCH_INV" -v ON_ERROR_STOP=1 <<SQL >/dev/null
INSERT INTO reservations (reservation_id, event_id, user_id, status, total_amount_cents, expires_at)
VALUES ('${RES_ID2}', '${EV_ID}', '44444444-4444-4444-8444-444444444402', 'HELD', 10000, NOW() + INTERVAL '10 minutes');
-- Drop partial unique index in scratch DB solely to inject a double-allocation corruption row
DROP INDEX IF EXISTS idx_reservation_items_active_seat;
INSERT INTO reservation_items (reservation_item_id, reservation_id, event_id, seat_id, section_code, row_label, seat_number, price_cents, status)
VALUES ('66666666-6666-4666-8666-666666666602', '${RES_ID2}', '${EV_ID}', '${SEAT_ID}', 'S00', 'R01', '01', 10000, 'HELD');
SQL

set +e
INVENTORY_DB="$SCRATCH_INV" ORDER_DB="$SCRATCH_ORD" PAYMENT_DB="$SCRATCH_PAY" \
    QUIESCENCE_TIMEOUT_SEC=10 A3_POLL_TIMEOUT_SEC=5 \
    bash "${SCRIPT_DIR}/k8s-audit.sh" "$TMP_RESULTS"
RC=$?
set -e

if [ "$RC" -eq 0 ]; then
    echo "[FAIL] Expected corrupted scratch state to fail k8s-audit.sh, got exit 0" >&2
    exit 1
fi
python3 - "${TMP_RESULTS}/audit.json" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
a1 = [i for i in d["items"] if i["id"] == "A1"][0]
if a1["status"] != "FAIL":
    raise SystemExit(f"[FAIL] Expected A1=FAIL, got {a1}")
print(f"[PASS] Corrupted A1 correctly detected: {a1['status']} | {a1['detail']}")
PYEOF

echo "=== [test-k8s-audit] ALL SELF-TESTS PASSED ==="
