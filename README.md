# Flash-Sale Ticketing Platform

[![CI](https://github.com/Doublespy8971/Ticketing-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Doublespy8971/Ticketing-platform/actions/workflows/ci.yml)

A distributed, event-driven flash-sale ticketing backend built with Java 21 (Spring Boot 3.5 / Spring Cloud Gateway) and Go 1.27, designed for strict zero-oversell inventory control under burst contention. It combines an atomic Redis Lua concurrency gate with PostgreSQL database-per-service ACID state, advisory-locked transactional outbox publishing, choreographed Kafka sagas (including retry/DLT routing and late-payment compensation), and hardened `k3d`/Kubernetes deployment automation.

---

## 1. System Architecture

```mermaid
flowchart LR
    Client["Client / k6 / E2E"] -->|"HTTP + JWT + Idempotency-Key"| Ingress["Traefik Ingress (:8088 in k3d)<br/>or Direct Host (:8080 in Compose)"]
    Ingress --> GW["gateway-service (:8080)<br/>Spring Cloud Gateway · RBAC · Rate Limit"]

    GW -->|"Lua token-bucket (fail-open)"| Redis[("Redis 7<br/>:6379")]
    GW -->|"POST /api/v1/reservations<br/>GET /api/v1/events/{id}/seats<br/>POST/PATCH /api/v1/admin/**"| Inv["inventory-service (:8081)<br/>Spring MVC · Outbox · ExpirySweeper"]
    GW -->|"POST /api/v1/orders/{id}/checkout<br/>GET /api/v1/orders/{id}"| Ord["order-service (:8082)<br/>Spring MVC · Saga · Outbox"]

    Inv -->|"Atomic Lua Gate<br/>(660s seat TTL + CAS release)"| Redis
    Inv -->|"ACID TX + Outbox"| InvDB[("postgres-inventory<br/>PG 16 · :5433")]
    Ord -->|"ACID TX + Outbox"| OrdDB[("postgres-order<br/>PG 16 · :5434")]
    Pay["payment-service (:8083)<br/>Spring MVC · Outbox · MockProvider"] -->|"ACID TX + Outbox"| PayDB[("postgres-payment<br/>PG 16 · :5435")]

    Inv -->|"200ms pg_try_advisory_lock poller"| Kafka[("Apache Kafka KRaft<br/>:9092 / :29092")]
    Ord -->|"200ms pg_try_advisory_lock poller"| Kafka
    Pay -->|"200ms pg_try_advisory_lock poller"| Kafka

    Kafka -->|"inventory.events"| Ord
    Kafka -->|"order.events (-retry-0/1, -dlt)"| Pay
    Kafka -->|"payment.events (-retry-0/1, -dlt)"| Inv
    Kafka -->|"payment.events (-retry-0/1, -dlt)"| Ord
    Kafka -->|"order.events"| Notif["notification-service (:8084)<br/>Go 1.27 · Stateless Worker"]
    Notif -->|"2-phase dedup SET NX<br/>(notif:dedup:*)"| Redis
```

| Service / Shared Module | Language / Framework | Data Store(s) | HTTP Port | Responsibility |
| :--- | :--- | :--- | :---: | :--- |
| `gateway-service` | Java 21, Spring Boot `3.5.16`, Spring Cloud Gateway `4.3.5` (WebFlux) | Redis 7 (rate limiting, fail-open) | `8080` (`8085` prod Actuator) | Edge routing, HS256 JWT validation, `ADMIN` RBAC, `X-User-Id`/`X-User-Roles` spoofing prevention, correlation IDs, per-user/per-IP token-bucket rate limiting. |
| `inventory-service` | Java 21, Spring Boot `3.5.16` (WebMVC, JDBC/Flyway) | `inventory_db` (PG 16), Redis 7 | `8081` | Event/seat catalog, atomic Lua multi-seat holds (`hold_inventory.lua`), stale-lock CAS reconciliation, authoritative 600s PG hold expiry (`ExpirySweeper`), outbox publisher. |
| `order-service` | Java 21, Spring Boot `3.5.16` (WebMVC, JDBC/Flyway) | `order_db` (PG 16) | `8082` | Deterministic order materialization (`order_id = reservation_id`), idempotent checkout, 15s min-TTL guard, saga state machine & late-payment refund trigger. |
| `payment-service` | Java 21, Spring Boot `3.5.16` (WebMVC, JDBC/Flyway) | `payment_db` (PG 16) | `8083` | Async Kafka consumer (`concurrency=6` in Compose), single-charge-per-order (`UNIQUE(order_id)`), retry/DLT handling, refunds via `MockPaymentProvider`. |
| `notification-service` | Go `1.27.3` (`segmentio/kafka-go`, `go-redis/v9`) | Redis 7 (`notif:dedup:*`) | `8084` (`/health`, `/ready`, `/metrics`) | Stateless consumer for `order.confirmed` & `order.cancelled` with partition watching, late-topic tolerance, and two-phase Redis claim/sent deduplication. |
| `ticketing-common`, `ticketing-outbox`, `ticketing-consumer` | Java 21 libraries | PG advisory locks / `processed_events` | — | Shared RFC 7807 `ProblemDetails`, UUIDv7 event envelopes, single-leader transactional outbox poller, idempotent Kafka consumer + exponential `-retry-0`/`-retry-1`/`-dlt`. |

---

## 2. Correctness Invariants & Failure Modes Proved

Verified across the 13 cross-service scenarios (`S1`–`S13`) in [`e2e-tests`](e2e-tests/README.md) with automated invariant auditing (`I1`–`I8`), plus unit and Testcontainers integration suites:

| Invariant / Failure Mode | Design Mechanism | Verification Proof | Audit Check |
| :--- | :--- | :--- | :--- |
| **Zero oversell under high contention** | Redis Lua multi-seat lock (`hold_inventory.lua`, sorted keys, `660s` TTL) + PostgreSQL partial unique index (`idx_reservation_items_active_seat`) & optimistic seat version checks; fail-closed `503` on Redis outage. | E2E **`S5`** (`205` users, `64` threads contending for `20` seats; `19` Wave 1 holds, `181` `409`, `0` `5xx`, `5` declined & re-bought in Wave 2) | `I1`, `I2` |
| **Transactional outbox & broker outage resilience** | Domain mutation and `outbox_events` insert share one local ACID transaction; `200ms` single-leader (`pg_try_advisory_lock`) poller publishes in creation order and buffers during outages. | E2E **`S8`** (`15s` Kafka broker stop with `30` in-flight orders -> all `30 CONFIRMED` within recovery budget); K8s `make k8s-outage-probe` (`15s`/`60s`/`150s` Kafka stops, `0` pod restarts) | `I6`, `I8` |
| **Late-payment compensation & refund** | When a buyer finishes payment after `ExpirySweeper` expires the hold (`600s` DB TTL), `inventory-service` emits `inventory.seat.confirmation_rejected` and `order-service` drives `CANCELLED_EXPIRED -> REFUND_PENDING -> CANCELLED_REFUNDED`. | E2E **`S4`** (`1` confirmed + `1` late payment automatically refunded in both DBs & `payment.refunded` emitted) | `I3`, `I4`, `I5` |
| **Stale Redis lock CAS reconciliation** | If post-commit Redis release lags behind PG commit, `ReservationService` detects `AVAILABLE` seats in `inventory_db` on `SEAT_TAKEN`, verifies `EXPIRED`/`RELEASED` holder status, and executes token-checked `release_inventory.lua` before retrying once. | [`ReservationServiceStaleLockTest`](inventory-service/src/test/java/com/ticketing/inventory/service/ReservationServiceStaleLockTest.java), [`RedisSeatGateUnitTest`](inventory-service/src/test/java/com/ticketing/inventory/redis/RedisSeatGateUnitTest.java), [`ReservationControllerIntegrationTest`](inventory-service/src/test/java/com/ticketing/inventory/api/ReservationControllerIntegrationTest.java) | `I1`, `I2` |
| **Idempotent checkout, retry, & duplicate replay** | SHA-256 request-hash `idempotency_keys` (`202` replay with `Idempotent-Replay: true`, `422` mismatch); Kafka `processed_events` (`UNIQUE(event_id, consumer_group)`); non-blocking `-retry-0`/`-retry-1`/`-dlt`. | E2E **`S6`** (replayed Kafka envelopes -> `0` extra outbox/notifications), **`S9`** (idempotent checkout), **`S10`** (`tok_error` retries via `-retry-0`), **`S11`** (`tok_refund_decline` preserves `REFUND_PENDING` & routes `1/1` to `-dlt`) | `I4`, `I7`, `I8` |
| **Crash recovery under `SIGKILL`** | PostgreSQL ACID rollback/commit, outbox recovery after advisory-lock disconnect, Kafka `15s` session timeout (`KAFKA-001`), and idempotent consumer re-delivery. | E2E **`S7`** (`SIGKILL` on `payment-service`, `inventory-service`, `order-service` with in-flight traffic -> `18.23s–18.48s` Compose recovery; `30.47s` k3d recovery; `0` lost holds or double charges) | `I1`–`I8` |
| **Gateway RBAC, anti-spoofing, & rate-limit isolation** | Edge strips caller `X-User-Id`/`X-User-Roles`, enforces `ADMIN` role on `/api/v1/admin/**`, fails open on Redis rate-limiter errors, and isolates per-user token buckets. | E2E **`S12`** (`403` non-admin, spoofed `X-User-Id` ignored -> `409 ORDER_NOT_READY`, `10x 429` isolated to User C while User B succeeds) | Gateway policy + `I1`–`I8` |

> **Latest Recorded E2E Baselines**:
> - Docker Compose ([`docs/e2e-report.md`](docs/e2e-report.md), `2026-11-16`): `12/12` enabled scenarios passed (`269.16s` total, `0` unexpected DLT messages); `S11` (`PAYMENT-001`) was subsequently fixed and verified passing (including in the k3d chaos run on `2026-12-06` in `49.87s` with `1/1` DLT).
> - Kubernetes `k3d` chaos run (`e2e-tests/target/e2e-report.md` (gitignored local artifact), `2026-12-06`): `5/5` `@Tag("chaos")` scenarios (`S4, S7, S8, S11, S13`) passed (`309.30s`, max recovery `36.15s <= 180s` budget, `0` invariant violations).

---

## 3. Verified Performance & Load-Test Results

All load tests were executed on a **single-node laptop** where all **17 monitored containers plus `grafana/k6:0.54.0` shared the same CPU and memory bus**:
- **Host**: `macOS 15.8.3 (24H241) x86_64`, `Intel(R) Core(TM) i7-8569U CPU @ 2.80GHz` (`4` physical / `8` logical cores), `16.0 GiB` host RAM, Docker VM `8 CPUs / 7.75 GiB`, PostgreSQL `16.4`, Java `21.0.13` (`768 MiB` per Java service container, `256 MiB` for `notification-service`).
- **Hard Data-Integrity Verdict Across All Runs**: **zero oversells (`A1 = 0`)**, **zero dead-letter growth (`A5 = 0`)**, **zero duplicate payments or succeeded payments on cancelled orders (`A6 = 0`)**, and **zero container restarts or OOM kills (`A9 = 0`)** in every run, including full-scale saturation ([`loadtest/FINDINGS.md`](loadtest/FINDINGS.md)).

### Full-Scale Before vs. After Tuning (`LOAD_SCALE=1.0`: `400 req/s` Flash + `25 journeys/s` Saga)

Tuning applied in [`LOAD-001`–`LOAD-004`](loadtest/FINDINGS.md): Kafka consumer concurrency raised from `1` to `6` (`payment-service`) / `3` (`order-service`, `inventory-service`), explicit G1GC + `768 MiB` Java limits, and HikariCP pools raised to `20`/`15`/`15`.

| Metric (`LOAD_SCALE=1.0`) | Baseline (`20261121T190134Z`) | After Tuning — 3-Run Median (`Range`) | Source |
| :--- | ---: | ---: | :--- |
| `payment-service-order-cg` Peak Consumer Lag | `1,478.0` | **`10.0`** (`6.0..13.0`, **-99.3%**) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L62) |
| Post-Run Quiescence Time | `125 s` (FAIL) | **`5 s` (PASS)** (`5..7 s`) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L74) |
| Journey Timeouts (`journeys_timed_out`) | `1,638` | **`0` median** (`0` in Runs 1 & 3; `1,353` in Run 2) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L53) |
| Checkout Journey Throughput | `10.56 j/s` | **`14.68 j/s`** (`11.26..16.71 j/s`) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L45) |
| Flash Sale Plateau 2 Throughput (`400` target) | `297.00 req/s` | `258.77 req/s` (`101.95..333.23 req/s`) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L44) |
| Gateway Total GC Pause (`SerialGC` -> `G1GC`) | `44.36 s` | **`16.918 s`** (`7.045..34.663 s`, **-62%**) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L69) |
| Audit Result (`A1`–`A9`, post-fix `A8` rule) | FAIL (`5/9`) | **3/3 consistency pass** (Run 2 had `+300` bounded `504` unknown holds: `5783 <= 6083 <= 9987`) | [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L190) |

### Breakpoint & Capacity Discovery Runs (`2026-11-22` / `2026-11-23`)

| Run | Condition | Result (`NO BREAKPOINT FOUND`) | Warmed SLO-Passing Steps Observed | Primary Bottlenecks Measured |
| :--- | :--- | :--- | :--- | :--- |
| **Hold Breakpoint** (`20261122T143407Z`) | **Battery Power (`45%`)**, host load `29.23..91.09` (pre-warmup harness) | `s01` (`25 req/s`) failed hold SLO (`p99 = 1673.96 ms > 300 ms`) -> **NO BREAKPOINT FOUND**; audit **PASS 9/9** (`A8: C=6218, R=6218`, quiesced `73 s`). | **`s08` (`200 req/s`)**: achieved `199.97 req/s`, `p50=14.96 ms`, `p95=103.30 ms`, **`p99=194.74 ms`**, `0%` errors, `0` dropped. (`s20=500 req/s` hit `495.63 req/s` / `p99=959.49 ms` before `s21` collapse.) | Battery CPU throttling (`1.4s–2.8s` G1 GC pauses), `gateway-service` `100%` container memory (`767.9 MiB`), `inventory-service` Hikari pending `167.0`. (`tail-analysis.md`: `0/78` windows populated because `s01` cold-start failure preceded the warm-up harness update.) |
| **Journey Breakpoint** (`20261122T145334Z`) | **Battery Power (`23%`)**, host load `19.42..41.85` (pre-warmup harness) | `s01` (`2 j/s`, `hold p99=543.42 ms`) and `s02` (`4 j/s`, `hold p99=387.94 ms`) failed hold SLO -> **NO BREAKPOINT FOUND**; `A1/A2/A4..A9` PASS (`A2: 10317==10317==10317`). | **`s03` (`6 j/s`)**, **`s04` (`8 j/s`)**, and **`s06` (`12 j/s`)** all passed: `s06` achieved `12.00 j/s`, `hold p99=198.26 ms`, `checkout p99=162.89 ms`, `saga p95=2495.80 ms`, `0` errors. Saturation began at `s07` (`14 j/s`). | Single-poller outbox throughput (`order-service` outbox age `35.562 s`, `inventory-service` `14.339 s`), `order-service` Hikari pending `169.0`, and shared 8-core host saturation (`LOAD-004`/`LOAD-005`). |
| **Quiet-Host Preflight** (`20261123T232505Z`) | AC Power (`97%`), after adding `90s` warm-up + `SharedArray` seeding | **Refused by preflight gate** before running traffic (`host load1 = 12.55 > 3.0` over `360s`, VM `343.5%` + `XprotectService 165.8%`). | Pending re-run on an idle AC-powered host (`load1 <= 3.0`) to record clean `outcome=created` vs overall p99 curves and `load-steady` / `load-sustained-x3`. | Host background contention documented cleanly in [`loadtest/FINDINGS.md`](loadtest/FINDINGS.md#L200-L206). |

> Notice: `make load-breakpoint` has not yet completed after the warm-up + quiet-host gate additions on an idle AC host, so `loadtest/sustainable-profile.json` and `make load-steady` results are intentionally not fabricated here.

---

## 4. Kubernetes Hardening & Resilience Verification

The Kubernetes deployment ([`deploy/k8s/base`](deploy/k8s/base/kustomization.yaml) and [`deploy/k8s/overlays/local`](deploy/k8s/overlays/local/kustomization.yaml)) runs on a 3-node `k3d` cluster (`v1.35.5+k3s1`) enforcing `pod-security.kubernetes.io/enforce=restricted` (`runAsNonRoot`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `RuntimeDefault` seccomp) across all 12 pods, zero secrets in Git, graceful shutdown (`SERVER_SHUTDOWN=graceful`, `25s` shutdown phase, `5s` `preStop` sleep, `terminationGracePeriodSeconds: 45`/`30`), `topologySpreadConstraints` (`maxSkew: 1`), `PodDisruptionBudgets`, and `autoscaling/v2` HPAs (deleted in `overlays/local`).

| Check | Command | Verified Result |
| :--- | :--- | :--- |
| **Schema & Security Lint** | `make k8s-lint` | **PASS** — `kubeconform` strict (`k8s 1.35.0`) + `kube-linter`: `base` (`62` resources, `0` errors), `overlays/local` (`57` resources, `0` errors; only 2 exclusions: `minimum-three-replicas`, `no-anti-affinity`). |
| **NetworkPolicy Isolation** | `make k8s-netpol-test` | **PASS=40, FAIL=0** — Default-deny Ingress+Egress + DNS allow (`kube-dns:53`); `14/14` ALLOW checks (including Traefik Ingress HTTP `200`), `24/24` DENY checks (cross-DB, cross-service, internet `1.1.1.1:443`, cross-namespace `netpol-probe`), plus `2/2` sensitivity control (deleting `default-deny-all` opens `payment-service:8083`, restoring re-blocks it). |
| **PodDisruptionBudget** | `make k8s-pdb-test` | **PASS** — On 2-replica `inventory-service` (`minAvailable: 1`), 1st pod eviction succeeded (`rc=0`), immediate 2nd eviction while replacement was not Ready returned `429 TooManyRequests`, then converged back to `2/2` Ready across nodes. |
| **Rollout & Pod-Kill Under Load** | `make k8s-rollout-test` | **`3,182` requests through Traefik Ingress**: **`0` `5xx`**, `0` `429`, `5` transport timeouts in `12.2s` during single-replica `gateway-service` rollout (`a-gw`); **`0` errors** across `inventory`, `order`, `payment` rollouts, graceful delete (`b-inv-del`), and `SIGKILL` (`c-pay-kill`). **Post-run audit (`make k8s-audit`)**: **PASS** (`14s` quiescence, `sold_seats=1585 == confirmed_res_items=1585 == confirmed_order_items=1585`, `0` lag, `0` DLT). |
| **Audit Self-Test** | `make k8s-audit-test` | **PASS** — Clean scratch state passes `A1`–`A6`; synthetic duplicate active `reservation_item` fails `A1` (`seats_with_multiple_active_items=1`). |
| **HPA v2 Live Scale-Out** | `make k8s-hpa-demo` | **PASS** — Temporary HPA (`min=2, max=4, CPU=50%`) on `inventory-service` under `25 req/s` Ingress load scaled `2 -> 4` replicas at `+45s` (`cpu: 49%/50%` -> `191%/50%`) and restored cleanly to `2`. |
| **Known Caveat (`e2e-k8s-fast`)** | [`docs/kubernetes.md`](docs/kubernetes.md#L330-L340) | Post-hardening `make e2e-k8s-fast` aborted in `3.488s` at `PreflightExtension` on cold boot (`gateway-service /actuator/health` returned `503` due to lazy Lettuce Redis handshake exceeding `200ms` before warming, even though `/actuator/health/readiness` was `200 UP`); reported without retrying per run rules. |

---

## 5. Observability & CI/CD Security

### Prometheus, Recording Rules & Grafana Dashboards

- **Metrics & SLOs** ([`docs/observability.md`](docs/observability.md)): Prometheus scrapes all 5 application services (`5s`) plus `kafka-exporter`, `redis-exporter`, and 3 `postgres-exporter` instances (`15s`). `slo.rules.yml` defines multi-window (`5m`/`30m`/`1h`/`6h`/`30d`) burn-rate recording rules targeting `99.95%` availability (`B = 0.0005`), hold `p99 <= 120ms` (`201`) / `<= 20ms` (`409`), and checkout `p99 <= 150ms` (`202`), paired with 20 alert rules in `alerts.rules.yml` and 20 operational runbooks under `docs/runbooks/`.
- **Dashboards as Code**: 5 read-only Grafana dashboards (`Platform Overview`, `Business Flow`, `Messaging`, `SLO`, `Dependencies`) generated via [`scripts/gen-dashboards.py`](scripts/gen-dashboards.py) and validated via `make dashboards-check`.

<details>
<summary>Verified Grafana Dashboard Captures (`docs/images/`)</summary>

#### Platform Overview
![Grafana Platform Overview](docs/images/grafana-platform-overview.png)

#### Business Flow
![Grafana Business Flow](docs/images/grafana-business-flow.png)

#### SLO & Error Budget Burn Rates
![Grafana SLO](docs/images/grafana-slo.png)

</details>

### CI/CD Pipeline & Vulnerability Posture

Defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (all actions pinned to 40-char commit SHAs, least-privilege `contents: read`, PR concurrency cancellation) and [`.github/workflows/nightly-e2e.yml`](.github/workflows/nightly-e2e.yml), with weekly updates in [`.github/dependabot.yml`](.github/dependabot.yml) (`maven`, `gomod`, `github-actions`, and all 5 `docker` service images):

| CI Job | Scope & Gate | Latest Verified Local Result |
| :--- | :--- | :--- |
| `maven-test` | Temurin JDK 21, `mvn -B -Daether.connector.http.retryHandler.count=5 test` across all 7 non-e2e modules; Testcontainers singleton cleanup (`@DirtiesContext(AFTER_CLASS)` + `*ContextShutdownTest`) | **PASS — `434/434` tests** (`ticketing-common` `24`, `ticketing-outbox` `17`, `ticketing-consumer` `31`, `gateway-service` `73`, `inventory-service` `134`, `order-service` `125`, `payment-service` `30`), `0` failures/errors/skipped, `0` Surefire fork JVM kills (`payment-service` concurrency test also `3/3` consecutive PASS). |
| `go-test` | Go `1.27.3` (from `notification-service/go.mod`), `go vet ./...` & `go test -race -v ./...` | **PASS — `75` tests across `10` packages** (`test` real-infra Testcontainers included). |
| `python-tests` | `python3 -m unittest discover -s scripts -p "test_*.py" -v`, `py_compile`, `bash -n` | **PASS — `28/28` unit tests**. |
| `k8s-lint` | `make k8s-lint` (`kubeconform` strict + `kube-linter`) | **PASS — `62` `base` + `57` `local` resources**, `0` errors. |
| `secret-scan` | Full git history (`fetch-depth: 0`) via `zricethezav/gitleaks:v8.24.2` respecting [`.gitleaksignore`](.gitleaksignore) (2 documented synthetic test fixtures only) | **PASS — full git history scanned, `0` leaks**. |
| `image-build-and-scan` + `trivy-fs-scan` | Builds all 5 service images (`apk upgrade --no-cache` on Java Alpine images, Go `1.27.3` + Distroless `nonroot`) and enforces Trivy `HIGH,CRITICAL`, `ignore-unfixed: true`, `exit-code: '1'` with [`.trivyignore.yaml`](.trivyignore.yaml) | **PASS — `6/6` scans exited `0`** (`5` container images + `trivy fs` across all 9 Maven POMs and `notification-service/go.mod`). Only 3 unused Spring Framework `7.0.9`-only CVEs (`CVE-2026-47884` `XsltView`, `CVE-2026-47890` SSE views, `CVE-2026-47892` WebFlux functional `RouterFunction`, expiring `2027-06-07`) are suppressed in [`.trivyignore.yaml`](.trivyignore.yaml). |
| `nightly-e2e` | Daily `03:00 UTC` + manual `workflow_dispatch`: installs `k3d v5.8.3`, `make k8s-up`, `make k8s-netpol-test`, `make k8s-pdb-test`, waits for `/actuator/health` `200`, runs `make e2e-k8s-fast`, uploads reports, destroys cluster in `always()`. | Validated with `rhysd/actionlint` (`exit 0`). |

---

## 6. Quickstart Commands

Prerequisites: Docker Engine/Desktop (`>= 8 GiB` VM RAM recommended), Java 21 + Maven, Go `1.27+`, Python 3, `jq`; for Kubernetes add `k3d` + `kubectl`. (Docker Compose and `k8s-forward` use the same host ports—stop one stack before starting the other.)

```bash
# 1. Local configuration (dev secrets only)
cp infra/.env.example infra/.env

# 2. Docker Compose full 10-container stack & tests
make stack-up                   # Build and start all services + Kafka/Redis/3x PG; waits until healthy
make e2e-fast                   # Fast functional E2E scenarios + global audit against Compose
make e2e-chaos                  # Chaos scenarios (SIGKILL, Kafka outage, late-payment compensation, DLT)
make e2e-full                   # Clean stack reset -> complete E2E suite (S1-S13)
make smoke-all                  # Service smoke scripts
make stack-down                 # Tear down Compose + observability stack

# 3. Observability & traffic generation
make obs-up                     # Start Prometheus (:9090), Grafana (:3000), and 5 exporters
make obs-rules-check            # Validate Prometheus & SLO/alert rules via promtool
make obs-targets-check          # Verify all 10 scrape targets are UP
make dashboards-check           # Validate provisioned Grafana dashboards
make metrics-check              # Drive sample traffic and verify metrics catalog & URI cardinality
make traffic                    # 3-minute mixed user traffic simulation

# 4. Unit & integration tests (no running Compose stack required; requires Docker for Testcontainers)
mvn -B test                     # 434 Maven tests across all 7 non-e2e modules
(cd notification-service && go vet ./... && go test -race ./...)
python3 -m unittest discover -s scripts -p "test_*.py" -v

# 5. Load testing (k6 in Docker; requires AC power & idle host load1 <= 3.0)
make load-preflight             # Quiet-host preflight check
make load-breakpoint            # Hold + journey staircase breakpoint discovery & sustainable-profile.json
make load-steady                # Steady-state hold plateau (RATE=100 MINUTES=5 SEAT_SUPPLY=ample)
make load-fresh                 # Full overload benchmark (400 req/s flash + 25 j/s journey)
bash scripts/test-loadtest-audit.sh

# 6. Kubernetes (k3d + Kustomize)
make k8s-lint                   # Render base & overlays/local -> kubeconform + kube-linter
make k8s-up                     # Create 3-node k3d cluster, import images, apply local overlay
make k8s-status                 # Show pods, services, ingress, HPA, PDB, NetworkPolicies, kubectl top
make k8s-forward                # Start 10 supervised host port-forwards (make k8s-forward-stop to stop)
make k8s-netpol-test            # Live NetworkPolicy matrix + sensitivity control test
make k8s-pdb-test               # Live PodDisruptionBudget eviction guard test
make k8s-rollout-test           # Live Ingress traffic during rolling restarts & SIGKILL + k8s-audit
make k8s-hpa-demo               # Optional temporary HPA v2 scale-out demo
make e2e-k8s-fast               # Fast E2E suite against k3d (E2E_BACKEND=k8s, budget=180s)
make e2e-k8s-chaos              # Chaos E2E suite against k3d
make k8s-down                   # Delete ticketing namespace (make k8s-destroy deletes k3d cluster)
```

---

## 7. Documentation Index

| Area | Document | What It Covers |
| :--- | :--- | :--- |
| **Architecture** | [Architecture Index](docs/ARCHITECTURE.md) | Master index linking all 10 architecture specs (`docs/arch/`). |
| **Services & Ownership** | [01-services.md](docs/arch/01-services.md) | Bounded contexts, ports, synchronous vs. async edges, forbidden actions. |
| **Saga & Choreography** | [02-saga.md](docs/arch/02-saga.md) | State machines, transition tables, late-payment compensation & timeouts. |
| **Kafka & Events** | [03-kafka.md](docs/arch/03-kafka.md) · [04-events.md](docs/arch/04-events.md) | KRaft setup, topics, partition keys, retry/DLT naming, `EventEnvelope` JSON schemas. |
| **Outbox & Idempotency** | [05-outbox-idempotency.md](docs/arch/05-outbox-idempotency.md) | Single-leader advisory-locked outbox polling, `idempotency_keys`, `processed_events`. |
| **APIs, PG & Redis** | [06-api.md](docs/arch/06-api.md) · [07-database.md](docs/arch/07-database.md) · [08-redis.md](docs/arch/08-redis.md) | REST/JWT/RFC 7807 contracts, PostgreSQL 16 DDL & constraints, Redis Lua scripts & CAS reconciliation. |
| **Conventions & Failures** | [09-conventions.md](docs/arch/09-conventions.md) · [10-failures.md](docs/arch/10-failures.md) · [DECISIONS.md](docs/DECISIONS.md) | Ports, env vars, health/readiness semantics, SLOs, failure matrix, ADRs. |
| **E2E Suite & Reports** | [e2e-tests/README.md](e2e-tests/README.md) · [e2e-tests/FINDINGS.md](e2e-tests/FINDINGS.md) · [docs/e2e-report.md](docs/e2e-report.md) | `I1`–`I8` invariant definitions, Compose/Kubernetes dual backend, verified findings & scenario reports. |
| **Load Testing** | [loadtest/README.md](loadtest/README.md) · [loadtest/FINDINGS.md](loadtest/FINDINGS.md) | k6 harness architecture, quiet-host gate, full before/after comparisons (`LOAD-001`–`LOAD-008`). |
| **Kubernetes** | [docs/kubernetes.md](docs/kubernetes.md) | `k3d` + Kustomize architecture, `restricted` PodSecurity, NetworkPolicy matrix, PDB/HPA/rollout results, known issues. |
| **Observability** | [docs/observability.md](docs/observability.md) | Metrics catalog, `slo.rules.yml`, `alerts.rules.yml`, Grafana dashboards & 20 runbooks. |
| **CI & Supply Chain** | [.github/workflows/ci.yml](.github/workflows/ci.yml) · [.github/workflows/nightly-e2e.yml](.github/workflows/nightly-e2e.yml) · [.trivyignore.yaml](.trivyignore.yaml) | CI gates, nightly `k3d` E2E, Dependabot, gitleaks allowlist, and narrow Trivy ignore rationale. |
