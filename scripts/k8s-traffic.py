#!/usr/bin/env python3
"""
Steady-rate Ingress traffic generator for Kubernetes rollout and kill tests.
Reuses load_env_defaults and mint_jwt from scripts/traffic.py without modifying it.
"""

import argparse
import json
import os
import queue
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from traffic import load_env_defaults, mint_jwt  # noqa: E402


class RequestLogger:
    def __init__(self, events_log_path):
        self.lock = threading.Lock()
        self.records = []
        self.events_file = open(events_log_path, "w", buffering=1) if events_log_path else None

    def record(self, ts, op, status, latency_ms, transport_error=False, error_msg=None):
        entry = {
            "ts": ts,
            "sec": int(ts),
            "op": op,
            "status": status,
            "latency_ms": round(latency_ms, 2),
            "transport_error": bool(transport_error),
        }
        if error_msg:
            entry["error"] = error_msg[:180]
        with self.lock:
            self.records.append(entry)
            if self.events_file is not None:
                self.events_file.write(json.dumps(entry) + "\n")

    def close(self):
        with self.lock:
            if self.events_file is not None:
                self.events_file.close()
                self.events_file = None


class IngressTrafficRunner:
    def __init__(self, gateway_url, jwt_secret, rate, concurrency, duration, out_dir):
        parsed = urllib.parse.urlparse(gateway_url.rstrip("/"))
        self.host_header = None
        if parsed.hostname:
            try:
                socket.getaddrinfo(parsed.hostname, parsed.port or 80)
                self.gateway_url = gateway_url.rstrip("/")
            except socket.gaierror:
                port_part = f":{parsed.port}" if parsed.port else ""
                self.gateway_url = parsed._replace(netloc=f"127.0.0.1{port_part}").geturl()
                self.host_header = parsed.hostname
        else:
            self.gateway_url = gateway_url.rstrip("/")
        self.jwt_secret = jwt_secret
        self.rate = max(1.0, float(rate))
        self.concurrency = max(1, int(concurrency))
        self.duration = int(duration)
        self.out_dir = out_dir
        os.makedirs(self.out_dir, exist_ok=True)

        self.logger = RequestLogger(os.path.join(self.out_dir, "requests.jsonl"))
        self.seat_pool = queue.Queue()
        self.seed_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.pace_lock = threading.Lock()
        self.next_slot = time.monotonic()

    def _pace(self):
        interval = 1.0 / self.rate
        while not self.stop_event.is_set():
            with self.pace_lock:
                now = time.monotonic()
                if now >= self.next_slot:
                    self.next_slot = max(now, self.next_slot) + interval
                    return True
                wait_for = self.next_slot - now
            if wait_for > 0:
                time.sleep(min(wait_for, 0.1))
        return False

    def http_call(self, method, path, token=None, body=None, idem_key=None, op="other", record_metric=True):
        url = f"{self.gateway_url}{path}"
        headers = {"Content-Type": "application/json", "Connection": "close"}
        if self.host_header:
            headers["Host"] = self.host_header
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if idem_key:
            headers["Idempotency-Key"] = idem_key
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)

        t_wall = time.time()
        t0 = time.monotonic()
        status = 0
        resp_data = None
        transport_err = False
        err_msg = None
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                status = resp.status
                raw = resp.read()
                if raw:
                    try:
                        resp_data = json.loads(raw.decode())
                    except Exception:
                        resp_data = raw.decode(errors="replace")
        except urllib.error.HTTPError as e:
            status = e.code
            try:
                resp_data = json.loads(e.read().decode())
            except Exception:
                resp_data = {}
        except Exception as e:
            status = 0
            transport_err = True
            err_msg = f"{type(e).__name__}: {e}"
        finally:
            latency_ms = (time.monotonic() - t0) * 1000.0
            if record_metric:
                self.logger.record(t_wall, op, status, latency_ms, transport_err, err_msg)

        return status, resp_data

    def seed_event(self, seat_count=1200):
        with self.seed_lock:
            admin_token = mint_jwt(str(uuid.uuid4()), ["ADMIN", "USER"], self.jwt_secret)
            now = time.time()
            ev_name = f"k8s-rollout-{int(now)}-{uuid.uuid4().hex[:6]}"
            drop_time = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - 60))
            event_time = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now + 86400))

            st, ev = self.http_call(
                "POST",
                "/api/v1/admin/events",
                token=admin_token,
                body={
                    "name": ev_name,
                    "venueName": "K8s Ingress Arena",
                    "dropTime": drop_time,
                    "eventTime": event_time,
                },
                record_metric=False,
            )
            if st not in (200, 201) or not isinstance(ev, dict) or "eventId" not in ev:
                raise RuntimeError(f"Failed to seed event via {self.gateway_url}: status={st} resp={ev}")

            event_id = ev["eventId"]
            # Bulk-create seats in chunks of 500
            created_seats = []
            for offset in range(0, seat_count, 500):
                chunk = min(500, seat_count - offset)
                seats = []
                for idx in range(offset, offset + chunk):
                    sec = f"S{idx // 100:02d}"
                    row = str((idx % 100) // 10 + 1)
                    num = str((idx % 10) + 1)
                    seats.append({
                        "sectionCode": sec,
                        "rowLabel": row,
                        "seatNumber": num,
                        "priceCents": 15000 + (idx % 4) * 1000,
                    })
                st_b, resp_b = self.http_call(
                    "POST",
                    f"/api/v1/admin/events/{event_id}/seats/bulk",
                    token=admin_token,
                    body={"seats": seats},
                    record_metric=False,
                )
                if st_b not in (200, 201) or not isinstance(resp_b, dict) or "seats" not in resp_b:
                    raise RuntimeError(f"Failed to seed seats for {event_id}: status={st_b} resp={resp_b}")
                for s in resp_b["seats"]:
                    created_seats.append((event_id, s["seatId"]))

            st_s, _ = self.http_call(
                "PATCH",
                f"/api/v1/admin/events/{event_id}/status",
                token=admin_token,
                body={"status": "ON_SALE"},
                record_metric=False,
            )
            if st_s != 200:
                raise RuntimeError(f"Failed to transition {event_id} to ON_SALE: status={st_s}")

            for item in created_seats:
                self.seat_pool.put(item)
            return event_id, len(created_seats)

    def _run_one_journey(self):
        if self.seat_pool.qsize() < 50:
            try:
                self.seed_event(500)
            except Exception:
                pass

        try:
            event_id, seat_id = self.seat_pool.get(timeout=1.0)
        except queue.Empty:
            return

        user_id = str(uuid.uuid4())
        user_token = mint_jwt(user_id, ["USER"], self.jwt_secret)

        if not self._pace():
            return
        st_hold, hold_body = self.http_call(
            "POST",
            "/api/v1/reservations",
            token=user_token,
            body={"eventId": event_id, "seatIds": [seat_id]},
            idem_key=str(uuid.uuid4()),
            op="hold",
            record_metric=True,
        )
        if st_hold != 201 or not isinstance(hold_body, dict) or "reservationId" not in hold_body:
            return

        res_id = hold_body["reservationId"]

        # Wait for order materialization (excluded from hold/checkout rate pacing or light poll)
        order_ready = False
        for _ in range(25):
            if self.stop_event.is_set():
                return
            st_ord, ord_body = self.http_call(
                "GET",
                f"/api/v1/orders/{res_id}",
                token=user_token,
                op="order_poll",
                record_metric=False,
            )
            if st_ord == 200 and isinstance(ord_body, dict) and ord_body.get("status") in ("RESERVED", "AWAITING_PAYMENT"):
                order_ready = True
                break
            time.sleep(0.15)

        if not order_ready or self.stop_event.is_set():
            return

        if not self._pace():
            return
        self.http_call(
            "POST",
            f"/api/v1/orders/{res_id}/checkout",
            token=user_token,
            body={"paymentMethodToken": "tok_success"},
            idem_key=str(uuid.uuid4()),
            op="checkout",
            record_metric=True,
        )

    def worker(self):
        while not self.stop_event.is_set():
            try:
                self._run_one_journey()
            except Exception:
                pass

    def run(self, ready_file=None, stop_file=None):
        ev_id, seeded = self.seed_event(2000)
        print(f"[k8s-traffic] Seeded event={ev_id} seats={seeded} target={self.gateway_url} rate={self.rate}/s", flush=True)
        if ready_file:
            with open(ready_file, "w") as f:
                f.write(ev_id + "\n")

        workers = [threading.Thread(target=self.worker, daemon=True) for _ in range(self.concurrency)]
        for w in workers:
            w.start()

        start = time.monotonic()
        try:
            while True:
                if stop_file and os.path.exists(stop_file):
                    break
                if self.duration > 0 and (time.monotonic() - start) >= self.duration:
                    break
                time.sleep(0.25)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop_event.set()
            for w in workers:
                w.join(timeout=3.0)
            self.logger.close()

        summary_path = os.path.join(self.out_dir, "traffic-summary.json")
        with open(summary_path, "w") as f:
            json.dump({
                "gateway_url": self.gateway_url,
                "rate": self.rate,
                "total_recorded": len(self.logger.records),
            }, f, indent=2)


def main():
    env = load_env_defaults()
    parser = argparse.ArgumentParser(description="Kubernetes Ingress Traffic Generator")
    parser.add_argument("--gateway-url", default="http://ticketing.localtest.me:8088")
    parser.add_argument("--jwt-secret", default=env.get("JWT_SECRET", "dev-only-hs256-secret-key-minimum-32-bytes-long!"))
    parser.add_argument("--rate", type=float, default=10.0)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--duration", type=int, default=0, help="Seconds (0 = run until --stop-file appears)")
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--ready-file", default="")
    parser.add_argument("--stop-file", default="")
    args = parser.parse_args()

    runner = IngressTrafficRunner(
        gateway_url=args.gateway_url,
        jwt_secret=args.jwt_secret,
        rate=args.rate,
        concurrency=args.concurrency,
        duration=args.duration,
        out_dir=args.out_dir,
    )
    runner.run(ready_file=args.ready_file or None, stop_file=args.stop_file or None)


if __name__ == "__main__":
    main()
