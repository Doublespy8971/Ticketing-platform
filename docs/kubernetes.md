# Kubernetes Deployment Guide (k3d + Kustomize)

Local Kubernetes deployment of the Flash-Sale Ticketing Platform on a 3-node `k3d` cluster (`1` server + `2` agents) managed with Kustomize (`deploy/k8s/base` and `deploy/k8s/overlays/local`).

---

## 1. Architecture

```mermaid
flowchart LR
    HostClient["Host Client / Browser"] -->|":8088 (HTTP)"| LB["k3d LoadBalancer (:80)"]
    LB --> Traefik["Traefik Ingress (ticketing.localtest.me)"]
    Traefik -->|":8080"| GW["gateway-service (10001)"]

    E2E["Host E2E Suite"] -->|"kubectl port-forward (8080-8084, 5433-5435, 6379, 29092)"| NS

    subgraph NS["Namespace: ticketing (PodSecurity: restricted)"]
        GW -->|":8081"| INV["inventory-service (x2, 10001)"]
        GW -->|":8082"| ORD["order-service (x1, 10001)"]
        GW -->|":8083"| PAY["payment-service (x2, 10001)"]
        GW -.->|"fail-open rate limit :6379"| REDIS["redis StatefulSet (999:1000)"]

        INV -->|":5432"| PGINV["postgres-inventory StatefulSet (70)"]
        INV -->|":6379"| REDIS
        INV -->|":9092"| KAFKA["kafka StatefulSet KRaft (1000)"]

        ORD -->|":5432"| PGORD["postgres-order StatefulSet (70)"]
        ORD -->|":9092"| KAFKA

        PAY -->|":5432"| PGPAY["postgres-payment StatefulSet (70)"]
        PAY -->|":9092"| KAFKA

        NOTIF["notification-service (x1, 65532 distroless)"] -->|":9092"| KAFKA
        NOTIF -->|":6379"| REDIS

        KINIT["kafka-init Job (1000)"] -->|"create-topics.sh :9092"| KAFKA
    end
```

---

## 2. Prerequisites & How to Run

### Prerequisites
- Docker Desktop / Docker Engine running (`>= 8 GiB` VM RAM recommended).
- `k3d` (`brew install k3d`) and `kubectl` (`brew install kubectl`).
- `infra/.env` present (copied from `infra/.env.example` if needed; never committed).
- Stop the Docker Compose stack before creating the cluster (`make stack-down && make obs-down`) so host ports `8080..8084`, `5433..5435`, `6379`, `29092`, `9090`, and `3000` are free.

### Commands

```bash
# 1. Render and validate base + local overlay (kubeconform strict + kube-linter via Docker)
make k8s-lint

# 2. Create k3d cluster (idempotent), build/tag/import images, create Secret, deploy local overlay, wait <=6m
make k8s-up

# 3. Inspect nodes, pods, services, ingress, and resource usage (kubectl top)
make k8s-status

# 4. Forward all 10 service/infra ports to localhost (matches Docker Compose host ports)
make k8s-forward

# 5. Run the unchanged fast end-to-end suite against the cluster
make e2e-fast

# 6. Stop background port-forwards cleanly
make k8s-forward-stop

# 7. Tail logs or rebuild & roll out a single service
make k8s-logs SERVICE=inventory-service
make k8s-redeploy SERVICE=inventory-service

# 9. Verify Kafka outage resilience across 15s, 60s, and 150s outages
make k8s-outage-probe

# 10. Regression guard (60s Kafka outage, fails if any pod restarts; run after changes to notification-service or Kafka manifests)
make k8s-outage-guard

# 11. Verify NetworkPolicies (ALLOW/DENY matrix + sensitivity control)
make k8s-netpol-test

# 12. Verify PodDisruptionBudget eviction guard on inventory-service
make k8s-pdb-test

# 13. Self-test scripts/k8s-audit.sh (clean baseline + corrupted A1 injection)
make k8s-audit-test

# 14. Steady-rate Ingress load during rolling restarts & pod kills + A1..A6 audit
make k8s-rollout-test

# 15. Optional temporary HPA v2 scale-out live demo on inventory-service
make k8s-hpa-demo

# 16. Reset namespace (deletes all pods, PVCs, Secrets, Jobs; keeps k3d cluster and cached images)
make k8s-down

# 17. Destroy the k3d cluster completely
make k8s-destroy
```

### Environment Variables
- `K3S_IMAGE`: Pinned k3s node image (default `rancher/k3s:v1.35.5-k3s1`).
- `K8S_SKIP_BUILD=1`: Skip `make stack-build` / `k3d image import` during `make k8s-up` when images are already imported into the cluster.
- `K8S_UP_TIMEOUT_SEC`: Readiness wait limit for `make k8s-up` (default `360`).
- `K8S_SCHEMA_VERSION`: Kubernetes JSON schema version passed to `kubeconform` (default `1.35.0`).

---

## 3. Port Map

| Component | In-Cluster Service DNS & Port | Host Port (`k8s-forward` / Ingress) | Notes |
| :--- | :--- | :--- | :--- |
| **Ingress (Gateway)** | `gateway-ingress` (`ticketing.localtest.me`) | `http://ticketing.localtest.me:8088` | k3d maps host `8088` -> Traefik LB `80` -> `gateway-service:8080` |
| **`gateway-service`** | `gateway-service.ticketing.svc.cluster.local:8080` | `127.0.0.1:8080` | Management port `8085` (prod base) is **never** exposed on the Service |
| **`inventory-service`** | `inventory-service.ticketing.svc.cluster.local:8081` | `127.0.0.1:8081` | Spring Boot WebMVC + Actuator |
| **`order-service`** | `order-service.ticketing.svc.cluster.local:8082` | `127.0.0.1:8082` | Spring Boot WebMVC + Actuator |
| **`payment-service`** | `payment-service.ticketing.svc.cluster.local:8083` | `127.0.0.1:8083` | Spring Boot WebMVC + Actuator |
| **`notification-service`** | `notification-service.ticketing.svc.cluster.local:8084` | `127.0.0.1:8084` | Go worker (`/health`, `/ready`, `/metrics`) |
| **`postgres-inventory`** | `postgres-inventory.ticketing.svc.cluster.local:5432` | `127.0.0.1:5433` | Database `inventory_db` |
| **`postgres-order`** | `postgres-order.ticketing.svc.cluster.local:5432` | `127.0.0.1:5434` | Database `order_db` |
| **`postgres-payment`** | `postgres-payment.ticketing.svc.cluster.local:5432` | `127.0.0.1:5435` | Database `payment_db` |
| **`redis`** | `redis.ticketing.svc.cluster.local:6379` | `127.0.0.1:6379` | Append-only (`--appendonly yes`), no keyspace notifications |
| **`kafka`** | `kafka.ticketing.svc.cluster.local:9092` (internal)<br>`kafka.ticketing.svc.cluster.local:29092` (external) | `127.0.0.1:29092` | Dual listener (see Section 8) |

---

## 4. Base vs Local Overlay

| Aspect | `deploy/k8s/base` (Production-Like) | `deploy/k8s/overlays/local` (Laptop / k3d) |
| :--- | :--- | :--- |
| **Application Replicas & HPA** | `gateway`, `inventory`, `order`, `payment`: `autoscaling/v2` HPA (`minReplicas: 2`, `maxReplicas: 6`, target CPU `70%`, `scaleUp` `stabilizationWindowSeconds: 0` + 2 pods/60s, `scaleDown` `300s`); `notification`: `1` (no static `replicas:` on HPA-managed Deployments) | `gateway`: `1`, `inventory`: `2`, `order`: `1`, `payment`: `2`, `notification`: `1`; all 4 HPAs deleted in `overlays/local/kustomization.yaml` so local laptops stay within Docker VM memory limits |
| **PodDisruptionBudgets** | `minAvailable: 1` (`unhealthyPodEvictionPolicy: AlwaysAllow`) on all 4 HTTP Deployments (`gateway`, `inventory`, `order`, `payment`) | `inventory-service` and `payment-service` keep `minAvailable: 1`; `gateway-service` and `order-service` PDBs are deleted in `overlays/local` because they run `replicas: 1` (keeping `minAvailable: 1` on a 1-replica Deployment blocks voluntary drains and fails `kube-linter` `pdb-min-available`) |
| **Topology & Graceful Shutdown** | `topologySpreadConstraints` (`maxSkew: 1`, `kubernetes.io/hostname`, `ScheduleAnyway`) + `terminationGracePeriodSeconds: 45` (`30` on `notification`), `preStop` sleep `5s`, `SERVER_SHUTDOWN=graceful`, `SPRING_LIFECYCLE_TIMEOUT_PER_SHUTDOWN_PHASE=25s` | Inherited from `base` (multi-replica `inventory` and `payment` pods spread across k3d nodes) |
| **Gateway Spring Profile** | `SPRING_PROFILES_ACTIVE=prod` (disables `/api/v1/auth/token`, binds Actuator to internal port `8085`) | `SPRING_PROFILES_ACTIVE=local` + `gateway-local-config` ConfigMap (`TICKETING_GATEWAY_ALLOW_INSECURE_DEV_SECRET=true`, `TICKETING_GATEWAY_DEV_TOKEN_ENABLED=true`, `TICKETING_GATEWAY_DEV_TOKEN_ALLOW_ADMIN=true`) so the unchanged E2E suite can request dev tokens |
| **Gateway Probes & Scrape Port** | `startupProbe`, `livenessProbe`, `readinessProbe`, and `prometheus.io/port` target named port `management` (`8085`) | Patched to main port `http` (`8080`) because `application-local.yml` serves Actuator on `8080` |
| **Image Tag & Pull Policy** | Controlled in one place via Kustomize `images` transformer | Tag `dev` (imported via `k3d image import` alongside `:<short-git-sha>`); `imagePullPolicy: IfNotPresent` patched onto all Deployments |
| **Kafka Topic Init** | `configMapGenerator` reads `infra/kafka/create-topics.sh` directly (not copied) | Inherited from base |

---

## 5. Security Posture

The `ticketing` namespace enforces **`pod-security.kubernetes.io/enforce=restricted`** (plus `audit=restricted`, `warn=restricted`). Every application pod, infrastructure StatefulSet, initContainer, and Job complies with `restricted` — **zero baseline downgrades were needed**.

| Workload | Image | ServiceAccount (`automount=false`) | UID : GID : fsGroup | `runAsNonRoot` | `readOnlyRootFilesystem` | Writable Volumes | `allowPrivilegeEscalation` / Caps / Seccomp |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- | :--- |
| `gateway-service` | `ticketing/gateway-service:dev` (Alpine JRE 21) | `gateway-service` | `10001:10001:10001` | `true` | `true` | `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `inventory-service` | `ticketing/inventory-service:dev` (Alpine JRE 21) | `inventory-service` | `10001:10001:10001` | `true` | `true` | `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `order-service` | `ticketing/order-service:dev` (Alpine JRE 21) | `order-service` | `10001:10001:10001` | `true` | `true` | `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `payment-service` | `ticketing/payment-service:dev` (Alpine JRE 21) | `payment-service` | `10001:10001:10001` | `true` | `true` | `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `notification-service` | `ticketing/notification-service:dev` (Distroless static) | `notification-service` | `65532:65532:65532` | `true` | `true` | `/tmp` (`emptyDir`), `/opt/kafka/logs` (`emptyDir` for `wait-for-order-topic` initContainer) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `kafka` | `apache/kafka:3.8.0` | `kafka` | `1000:1000:1000` | `true` | `true` | `/var/lib/kafka/data` (PVC), `/opt/kafka/config`, `/opt/kafka/logs`, `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `kafka-init` | `apache/kafka:3.8.0` | `kafka-init` | `1000:1000:1000` | `true` | `true` | `/opt/kafka/logs`, `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `postgres-{inventory,order,payment}` | `postgres:16.4-alpine` | `postgres-*` | `70:70:70` | `true` | `true` | `/var/lib/postgresql/data` (PVC, `PGDATA=.../pgdata`), `/var/run/postgresql`, `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `redis` | `redis:7.4.1-alpine` | `redis` | `999:1000:1000` | `true` | `true` | `/data` (PVC), `/tmp` (`emptyDir`) | `false` / `drop: [ALL]` / `RuntimeDefault` |
| `wait-for-deps` initContainers | `busybox:1.36.1` | Inherited from pod | Inherited (`10001` / `65532`) | `true` | `true` | None needed | `false` / `drop: [ALL]` / `RuntimeDefault` |

---

## 6. Probe Design & Startup Dependency Ordering

### Probe Configuration

All Java services use Spring Boot's dedicated Kubernetes probe groups — **never** the aggregate `/actuator/health` endpoint:

| Service | Startup Probe (`failureThreshold=30, period=5s`) | Liveness Probe | Readiness Probe | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `gateway-service` | `HTTP GET /actuator/health/readiness` (`management:8085` base / `http:8080` local) | `HTTP GET /actuator/health/liveness` (`livenessState`) | `HTTP GET /actuator/health/readiness` (`readinessState`) | Excludes Redis (rate limiting fails open) and downstream HTTP reachability so a Redis blip never evicts gateway pods. |
| `inventory-service` | `HTTP GET /actuator/health/readiness` (`:8081`) | `HTTP GET /actuator/health/liveness` (`livenessState`) | `HTTP GET /actuator/health/readiness` (`readinessState,db,redis`) | Fails closed on Redis or PostgreSQL outage (seat hold gate requires both); Kafka excluded because the transactional outbox buffers events. |
| `order-service` | `HTTP GET /actuator/health/readiness` (`:8082`) | `HTTP GET /actuator/health/liveness` (`livenessState`) | `HTTP GET /actuator/health/readiness` (`readinessState,db`) | Fails closed on PostgreSQL outage; Kafka excluded due to transactional outbox. |
| `payment-service` | `HTTP GET /actuator/health/readiness` (`:8083`) | `HTTP GET /actuator/health/liveness` (`livenessState`) | `HTTP GET /actuator/health/readiness` (`readinessState,db`) | Fails closed on PostgreSQL outage; Kafka excluded due to transactional outbox. |
| `notification-service` | `HTTP GET /ready` (`:8084`) | `HTTP GET /health` | `HTTP GET /ready` (Kafka TCP + Redis `PING`) | Implemented directly in the Go service (`internal/health/health.go`). |
| `kafka` | `TCP :9092` | `TCP :9092` | `TCP :9092` | Kafka only opens the `:9092` acceptor after KRaft recovery and broker unfencing complete. Using `tcpSocket` avoids the chicken-and-egg deadlock where `kafka-topics.sh` resolves `kafka.ticketing.svc.cluster.local:9092` before the pod enters Service endpoints. |
| `postgres-*` | — | `pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d <db>` | `pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d <db>` | Native PostgreSQL readiness verification. |
| `redis` | — | `redis-cli ping` | `redis-cli ping` | Native Redis readiness verification. |

### Startup Dependency Ordering (InitContainers)
- Every dependency-bound application (`inventory-service`, `order-service`, `payment-service`, `notification-service`) uses a lightweight `busybox:1.36.1` `wait-for-deps` initContainer with a **180-second bounded wait** per dependency (`postgres-*`, `redis`, `kafka`) that logs the exact missing dependency on timeout. This prevents application `CrashLoopBackOff` restarts when infrastructure starts concurrently.
- `notification-service` additionally runs a `wait-for-order-topic` initContainer (`apache/kafka:3.8.0`, UID/GID `1000`, `readOnlyRootFilesystem: true`, 180-second timeout) calling `kafka-topics.sh --describe --topic order.events`. Because `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` and `segmentio/kafka-go` subscribes immediately on startup, starting before `kafka-init` creates `order.events` leaves `notification-service-order-cg` stalled with unread lag; waiting for topic existence prevents this race.
- `gateway-service` intentionally has **no blocking Redis or downstream initContainer** so gateway pods can start or recycle cleanly even during a Redis outage (matching its fail-open readiness semantics).
- `kafka-init` uses a `wait-for-kafka` initContainer (`apache/kafka:3.8.0`, 180-second timeout) calling `kafka-topics.sh --list` before executing `create-topics.sh`.

---

## 7. Secrets Flow

- **No secret value is ever committed to Git** (no `Secret` YAML exists under `deploy/k8s/`).
- At deploy time, `scripts/k8s-secrets.sh` reads `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `JWT_SECRET` from `infra/.env` (failing with a clear error if `infra/.env` or any required key is missing), streams a manifest via `kubectl create secret generic ticketing-secrets --namespace ticketing --from-literal=... --dry-run=client -o yaml | kubectl apply -f -`, and never writes secret values to disk or prints them to stdout/stderr.
- Workloads consume credentials exclusively through `env[].valueFrom.secretKeyRef`.

---

## 8. Kafka Dual-Listener Trade-Off

`kafka` runs in single-broker KRaft mode with two client listeners:
- `INTERNAL://:9092` advertised as `kafka.ticketing.svc.cluster.local:9092` (used by in-cluster services and `kafka-init`).
- `EXTERNAL://:29092` advertised as `localhost:29092` (used by host-side clients such as `e2e-tests`'s `KafkaProbe` over `kubectl -n ticketing port-forward svc/kafka 29092:29092`).

**Trade-offs**:
1. Works seamlessly for host-local development/E2E tools via `kubectl port-forward` without NodePort or LoadBalancer TCP routing.
2. Only works for a **single broker** (multi-broker clusters require unique advertised addresses per broker, such as separate per-broker NodePorts/LoadBalancers or SNI routing via Strimzi).
3. `localhost:29092` is only reachable from the machine running `kubectl port-forward` and uses plaintext (no TLS or SASL).

---

## 9. Hardening: NetworkPolicies, PDBs, HPA, Topology & Graceful Shutdown

### NetworkPolicy Matrix (`deploy/k8s/base/network/`)

`default-policies.yaml` applies `default-deny-all` (`policyTypes: [Ingress, Egress]`, empty `podSelector`) and `allow-dns-egress` (`UDP`/`TCP 53` to `namespaceSelector: kubernetes.io/metadata.name=kube-system` + `podSelector: k8s-app=kube-dns`) across namespace `ticketing`. Service policies only whitelist required East-West flows; downstream services that accept no pod-initiated connections or initiate no outbound calls restrict unused directions to empty/denied via `default-deny-all`:

| Policy File / Name | Subject (`podSelector`) | Allowed Ingress | Allowed Egress (beyond DNS) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `default-deny-all` | All pods (`{}`) | None | None | Default-deny baseline for every pod in `ticketing`. |
| `allow-dns-egress` | All pods (`{}`) | — | `kube-system` / `k8s-app=kube-dns` TCP+UDP `53` | Allows CoreDNS resolution for service DNS names. |
| `gateway-service-netpol` | `gateway-service` | `kube-system` / `app.kubernetes.io/name=traefik` TCP `8080` | `inventory-service:8081`, `order-service:8082`, `redis:6379` | Public HTTP ingress enters via Traefik; gateway only calls inventory, order, and Redis (fail-open rate limiter). |
| `inventory-service-netpol` | `inventory-service` | `gateway-service` TCP `8081` | `postgres-inventory:5432`, `redis:6379`, `kafka:9092` | Holds/releases seats via Redis + Postgres and publishes outbox events to Kafka. |
| `order-service-netpol` | `order-service` | `gateway-service` TCP `8082` | `postgres-order:5432`, `kafka:9092` | Owns order state machine and Saga choreography with Kafka + Postgres. |
| `payment-service-netpol` | `payment-service` | **Denied** (inherits `default-deny-all` Ingress; `Egress`-only policy) | `postgres-payment:5432`, `kafka:9092` | Strictly event-driven worker consuming `order.events`; zero inbound HTTP callers allowed. |
| `notification-service-netpol` | `notification-service` | **Denied** (inherits `default-deny-all` Ingress; `Egress`-only policy) | `kafka:9092`, `redis:6379` | Event consumer writing notification state/counters via Kafka + Redis. |
| `kafka-netpol` | `kafka` | `inventory-service`, `order-service`, `payment-service`, `notification-service`, `kafka-init`, `kafka` TCP `9092`; `kafka` TCP `9093` | `kafka` TCP `9092`, `9093` (self KRaft controller/broker) | Only messaging producers/consumers/init and KRaft self-communication. |
| `kafka-init-netpol` | `kafka-init` | **Denied** (inherits `default-deny-all` Ingress) | `kafka:9092` | One-shot topic creation Job (`create-topics.sh`). |
| `postgres-inventory-netpol` | `postgres-inventory` | `inventory-service` TCP `5432` | **Denied** | Strict database-per-service isolation (gateway/order/payment blocked). |
| `postgres-order-netpol` | `postgres-order` | `order-service` TCP `5432` | **Denied** | Strict database-per-service isolation. |
| `postgres-payment-netpol` | `postgres-payment` | `payment-service` TCP `5432` | **Denied** | Strict database-per-service isolation. |
| `redis-netpol` | `redis` | `gateway-service`, `inventory-service`, `notification-service` TCP `6379` | **Denied** | Only services with Redis dependencies can reach Redis (`order`/`payment` blocked). |

**What NetworkPolicies do not cover**:
- **Kubelet health probes**: `startupProbe`, `livenessProbe`, and `readinessProbe` originate from node host/kubelet networks and bypass pod-level NetworkPolicy restrictions by design in Kubernetes CNI/k3s.
- **Operator `kubectl port-forward`**: Port-forwards tunnel streams through the Kubernetes API server and node kubelet directly onto pod loopback interfaces (`127.0.0.1`), bypassing CNI pod Ingress filtering.
- **Transport encryption**: NetworkPolicies enforce L3/L4 reachability only; allowed flows remain plaintext until mTLS is added.
- **No external internet egress**: Application and database pods have zero CIDR egress rules (`0.0.0.0/0` blocked except kube-dns TCP/UDP `53`).

**Measured NetworkPolicy Verification (`make k8s-netpol-test`)**:
- Executed live against k3d (`PASS=40, FAIL=0`):
  - **ALLOW (14/14 PASS)**: all legitimate service-to-service/DB/Redis/Kafka flows, restricted cross-namespace probe pod `netpol-probe` positive control (`kube-dns.kube-system.svc.cluster.local:53` `CONNECTED`), and HTTP `200` through Traefik Ingress (`--resolve ticketing.localtest.me:8088:127.0.0.1` -> `POST /api/v1/auth/token`).
  - **DENY (24/24 PASS)**: cross-DB (`gateway->postgres-inventory`, `inventory->postgres-order/payment`, `order->postgres-inventory`, `payment->postgres-order`), disallowed app-to-app (`gateway->payment`, `inventory->order/payment`, `order->inventory`, `payment->inventory`), disallowed infra (`gateway->kafka`, `order->redis`, `payment->redis`), internet egress (`1.1.1.1:443` from all 5 app identities), and cross-namespace `netpol-probe` ingress into all `ticketing` workloads.
  - **Sensitivity Control (2/2 PASS)**: deleting `default-deny-all` immediately allowed `netpol-probe -> payment-service:8083` (`CONNECTED` in 1408ms); restoring `default-deny-all` re-blocked it (`BLOCKED` in 2065ms).

### PodDisruptionBudgets, Topology Spread & Graceful Shutdown

- **PodDisruptionBudgets (`deploy/k8s/base/apps/pdb.yaml`)**: `minAvailable: 1` (`unhealthyPodEvictionPolicy: AlwaysAllow`) for `gateway`, `inventory`, `order`, and `payment` in `base`; `gateway` and `order` PDBs are removed in `overlays/local` where those Deployments run single replicas. Verified live with `make k8s-pdb-test`: evicting 1st `inventory-service` pod succeeded (`rc=0`, HTTP 201 `Status`), immediately evicting the 2nd pod while the replacement was not yet Ready returned `429 TooManyRequests` (`Cannot evict pod as it would violate the pod's disruption budget`), and deployment converged back to `2/2` Ready across `k3d-ticketing-agent-0` and `k3d-ticketing-agent-1`.
- **Topology Spread**: All 4 Java Deployments use `topologySpreadConstraints` (`maxSkew: 1`, `topologyKey: kubernetes.io/hostname`, `whenUnsatisfiable: ScheduleAnyway`), observed spreading 2-replica `inventory-service` and `payment-service` across distinct k3d nodes (`k3d-ticketing-server-0`, `k3d-ticketing-agent-0`, `k3d-ticketing-agent-1`).
- **Graceful Shutdown**: Java Deployments set `terminationGracePeriodSeconds: 45`, `SERVER_SHUTDOWN=graceful`, `SPRING_LIFECYCLE_TIMEOUT_PER_SHUTDOWN_PHASE=25s`, and `preStop` `sleep 5s` so Kubernetes removes terminated pod endpoints from kube-proxy/Traefik before Jetty/Netty stops accepting new connections. `notification-service` uses `terminationGracePeriodSeconds: 30` and `preStop` `sleep 5s`.

### Measured Rollout, Pod-Kill & HPA Results

Measured via `make k8s-rollout-test` (`10 req/s` continuous booking-and-checkout traffic through Traefik Ingress `http://ticketing.localtest.me:8088`, concurrency 8, automated fallback to `127.0.0.1:8088` with `Host: ticketing.localtest.me` when offline DNS cannot resolve `*.localtest.me`):

| Scenario | Description | Reqs | `5xx` | Transport Errors | `429` | p95 (ms) | Max (ms) | Error Window | Observed Termination |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `a-inv` | Rollout restart `inventory-service` (2 replicas) | 745 | 0 | 0 | 0 | 113.7 | 536.1 | 0.0s | `Error (exitCode=143)` |
| `a-ord` | Rollout restart `order-service` (1 replica) | 313 | 0 | 0 | 0 | 102.6 | 388.9 | 0.0s | Watch closed on delete |
| `a-pay` | Rollout restart `payment-service` (2 replicas) | 616 | 0 | 0 | 0 | 132.2 | 711.1 | 0.0s | Watch closed on delete |
| `a-gw` | Rollout restart `gateway-service` (1 replica) | 358 | 0 | 5 | 0 | 2917.5 | 5038.0 | 12.2s | Watch closed on delete (`0:5, 201:177, 202:176`) |
| `b-inv-del` | Graceful delete 1 `inventory-service` pod | 382 | 0 | 0 | 0 | 484.4 | 2528.9 | 0.0s | `Error (exitCode=143)` |
| `c-pay-kill` | Force delete 1 `payment-service` pod (`grace=0`) | 10 | 0 | 0 | 0 | 3482.1 | 3482.1 | 0.0s | `ForceDeleted grace=0 (SIGKILL)` |
| `d-gw` | Rollout restart single-replica `gateway-service` | 329 | 0 | 0 | 0 | 520.5 | 2186.5 | 0.0s | Watch closed on delete |
| **OVERALL** | Full rollout + kill run (`2000` seats seeded) | **3182** | **0** | **5** | **0** | **482.4** | **5038.0** | **12.2s** | Statuses: `0:5, 201:1592, 202:1585` |

- **Post-Run Audit (`scripts/k8s-audit.sh`, `OVERALL K8S AUDIT: PASS`)**:
  - **Quiescence**: PASS in `14s` (`outbox unpublished: 0/0/0`, `kafka lag: 0`).
  - **A1** (single active reservation per seat): PASS (`seats_with_multiple_active_items=0`).
  - **A2** (`SOLD == CONFIRMED` res & order items): PASS (`sold_seats=1585, confirmed_res_items=1585, confirmed_order_items=1585, total_seats=2000`).
  - **A3** (outbox published < 30s): PASS (`0 rows > 30s`).
  - **A4** (payment invariants): PASS (`duplicate_order_payments=0, succeeded_payment_on_cancelled_order=0`).
  - **A5** (Kafka lag): PASS (`total_lag=0`).
  - **A6** (DLT growth): PASS (`0 growth across all DLT partitions`).
- **Audit Self-Test (`make k8s-audit-test`)**: PASS on both Case 1 (clean scratch DB) and Case 2 (injected duplicate active `reservation_item` after dropping `idx_reservation_items_active_seat` -> detected `A1 FAIL | seats_with_multiple_active_items=1`).
- **HPA Live Demo (`make k8s-hpa-demo`)**: Applied temporary `autoscaling/v2` HPA (`min=2, max=4, CPU=50%`) on `inventory-service` under `25 req/s` Ingress load (`k3d` metrics-server): scaled `2 -> 4` replicas at `+45s` (`cpu: 49%/50%` at +15s -> `125%/50%` at +30s -> `191%/50%` at +45s) and restored cleanly to `2` replicas on cleanup.

---

## 10. Observability, Linting & Assumptions

- **In-cluster Prometheus is out of scope** for this step; all 5 application pods carry `prometheus.io/scrape: "true"`, `prometheus.io/path`, and `prometheus.io/port` annotations (`8085` on `gateway-service` in base `prod`, patched to `8080` in `local`) ready for future Prometheus scraping.
- **Autoscaling vs local limits**: `deploy/k8s/base/apps/hpa.yaml` configures `autoscaling/v2` HPAs for all 4 Java services, while `overlays/local` deletes them to preserve predictable local laptop RAM budgets (`6,400 MiB` container limit sum).
- **`kubectl kustomize --load-restrictor=LoadRestrictionsNone`** is used by `scripts/k8s-lint.sh`, `scripts/k8s-up.sh`, and `scripts/k8s-cluster.sh` so `deploy/k8s/base/kustomization.yaml` can generate the `kafka-init-script` ConfigMap directly from `infra/kafka/create-topics.sh` without duplicating the script.
- **`deploy/k8s/.kube-linter.yaml`** enables all default checks plus `run-as-non-root`, `no-read-only-root-fs`, `unset-cpu-requirements`, `unset-memory-requirements`, `latest-tag`, and `privilege-escalation-container`, with only two documented exclusions (`minimum-three-replicas` and `no-anti-affinity`). `make k8s-lint` validates **62 resources in `base`** and **57 resources in `overlays/local`** with 0 errors (`pdb-min-available` satisfied cleanly without excluding it).
- **Docker VM Memory**: On a `9.87 GiB` (`10,105 MiB`) Docker VM used during acceptance verification, the sum of local overlay main-container memory limits is `6,400 MiB` (`63.3%`, keeping margin for HPA scale-out tests; on smaller `7.75 GiB` VMs `scripts/k8s-cluster.sh` emits a `> 75%` warning).

---

## 11. Production Gaps (Honest Limits)

This k3d deployment is hardened for restricted PodSecurity, L3/L4 NetworkPolicies, PDBs, graceful shutdown, and (in `base`) HPA v2 + spread constraints, **not** production-ready as-is:
1. **Single Kafka broker (KRaft, RF=1, `min.insync.replicas=1`)**: No fault tolerance or partition replication; production requires a >=3-broker cluster (e.g., Strimzi or managed Kafka) with RF=3 and `min.insync.replicas=2`.
2. **Single PostgreSQL instance per service**: No streaming replication, automatic failover, or automated backups/PITR; production requires managed PostgreSQL or an HA operator (e.g., CloudNativePG).
3. **Single Redis instance**: No Sentinel or Cluster HA; Redis restart briefly makes `inventory-service` NotReady (fail-closed) and `gateway-service` rate-limiting fail-open.
4. **No TLS / mTLS**: NetworkPolicies restrict L3/L4 reachability, but all permitted pod-to-pod traffic (HTTP, JDBC, Redis, Kafka) and Traefik Ingress traffic remain plaintext; production requires cert-manager TLS termination at Ingress and mTLS/TLS (e.g., service mesh or TLS listeners) for internal services and data stores.
5. **No external secret manager**: Secrets are pushed from `infra/.env` via `kubectl`; production requires External Secrets Operator / Vault / cloud KMS with rotation.
6. **No in-cluster Prometheus, Alertmanager, or log aggregation**: Pod scrape annotations are present, but in-cluster observability stack deployment is out of scope here.
7. **Local-path storage (`local-path` StorageClass)**: PVCs are pinned to individual k3d nodes with no cross-node replication or snapshots.
8. **Single-replica `gateway` and `order` in `overlays/local`**: Intentional local laptop sizing means a `gateway-service` rollout can still drop brief bursts of in-flight connections (`5` transport errors during `a-gw`), whereas `base` sets HPA `minReplicas: 2` + `minAvailable: 1` PDBs for all 4 HTTP services.
9. **Host DNS resolution for `*.localtest.me`**: Offline/rebind-protected environments may not resolve `ticketing.localtest.me` natively (`curl` requires `--resolve ticketing.localtest.me:8088:127.0.0.1`; `scripts/k8s-traffic.py` falls back automatically to `127.0.0.1:8088` with `Host: ticketing.localtest.me`).

---

## 12. Kubernetes End-to-End Test Suite (E2E Mode)

The platform E2E harness (`e2e-tests`) supports execution against both Docker Compose (default) and Kubernetes via the `PlatformBackend` abstraction (`ComposeBackend` vs `K8sBackend`), toggled via `E2E_BACKEND=compose|k8s`.

### Running E2E on Kubernetes
```bash
# 1. Run fast functional scenarios against k3d
make e2e-k8s-fast

# 2. Run chaos and fault-injection scenarios against k3d
make e2e-k8s-chaos

# 3. Full workflow: fast suite -> cluster reset -> chaos suite
make e2e-k8s
```

### K8sBackend Architecture & Mechanics
- **Workload Mapping & Dynamic Discovery**: `gateway-service`, `inventory-service`, `order-service`, `payment-service`, and `notification-service` are managed as `Deployments`; `kafka`, `redis`, and `postgres-*` are managed as `StatefulSets`. Workload kind and label selectors (`spec.selector.matchLabels`) are dynamically queried from the cluster (`kubectl get deployment,statefulset`) rather than hardcoding static labels.
- **Hard Crash (`kill`)**: Forcefully deletes all pods matching the workload selector (`kubectl delete pod -l <selector> --grace-period=0 --force`). This simulates an abrupt SIGKILL while the Kubernetes controller automatically creates replacement pods.
- **Service Stop (`stop`)**: Remembers desired replicas in memory and persists them to `e2e-tests/target/k8s-replicas.json` (preventing overwrite on repeated stops), scales the workload to `0` (`kubectl scale <kind> <name> --replicas=0`), and awaits full pod termination.
- **Service Start (`start`)**: Restores the remembered replica count (or manifest default), scales back up, and waits until the workload is fully ready.
- **Pause / Unpause Semantics**: Kubernetes does not expose a native pause primitive without direct cgroup freezer access. `pause` is intentionally implemented as `stop` (scale to 0) and `unpause` as `start` (scale to desired replicas). This maintains semantic equivalence for test scenarios where the consumer must be absent while events are produced.
- **Readiness Verification (`waitUntilHealthy`)**: Verifies rollout completion (`kubectl rollout status`), verifies Kafka consumer group stability (`ConsumerGroupState.STABLE` with active members via `KafkaProbe`), and for infrastructure restarts (`kafka`, `redis`, `postgres-*`), awaits local TCP port reachability on the supervised `k8s-forward` tunnels.
- **Failover Budget Trade-Off (`180s`)**: `E2E_FAILOVER_BUDGET_SECONDS` defaults to `60s` on Compose and is configured to `180s` for Kubernetes in `Makefile`. A pod failover on Kubernetes entails container scheduling, initContainer dependency checks (`wait-for-deps`), JVM cold start, Spring Boot readiness probe intervals (`failureThreshold=30, period=5s`), and Kafka consumer group rejoining. As a result, recovery numbers on Kubernetes are not directly comparable to Docker Compose container restarts.

---

## 13. Known Issues

- **Hardening acceptance failure in `make e2e-k8s-fast` (`2026-12-06T11:58:58Z`) — stopped without retry**:
  - **Context**: Because `make k8s-rollout-test` and `make k8s-hpa-demo` populate transactional and outbox rows (`CleanBaselineVerifier` rejects dirty baselines), the `ticketing` namespace was cleanly reset (`make k8s-forward-stop && make k8s-down && K8S_SKIP_BUILD=1 make k8s-up && make k8s-forward`) prior to `make e2e-k8s-fast`.
  - **First invocation (`task-14758`, `11:58:29Z`)**: Failed at `PreflightExtension` in `3.785s` (`ConnectException` on `http://localhost:8080/actuator/health`) because the standalone command session running `make k8s-forward` exited and its process-group cleanup terminated the 10 forked `k8s-forward` supervisors (`0/10` running while all cluster pods remained `1/1 Running` with `RESTARTS=0`). None of the E2E scenarios ran.
  - **Measured session invocation (`task-14765`, `11:58:58Z`)** (with `make k8s-forward` running in the same shell session as `make e2e-k8s-fast`): `PreflightExtension` reached `gateway-service:8080` and failed in `3.488s` on `http://localhost:8080/actuator/health` returning `HTTP 503 body={"status":"DOWN","groups":["liveness","readiness"]}` (19 tests run: 18 `InvariantAuditorTest` + `ApiRetryDecisionTest` unit tests passed; `TicketingPlatformE2ETest` aborted before scenarios `s1`–`s13`; `e2e-k8s-chaos` was not executed because acceptance stops on failure without repeating until green).
  - **Collected Cluster Evidence**:
    - `kubectl -n ticketing get pods`: All 12 workload pods `1/1 Running` (`RESTARTS=0`), `kafka-init` `0/1 Completed`; `gateway-service-57c6545646-pjczp` (`10.42.0.34`, `k3d-ticketing-server-0`), `redis-0` (`10.42.1.76`, `k3d-ticketing-agent-0`).
    - `kubectl -n ticketing describe deployment/gateway-service` & `pod/gateway-service-57c6545646-pjczp`: `Liveness`/`Readiness`/`Startup` probes target `/actuator/health/liveness` and `/actuator/health/readiness` (`http:8080`); `5` initial startup probe connection-refused warnings during JVM boot before becoming healthy (`1/1`), no restarts or evictions.
    - `kubectl -n ticketing logs -l app.kubernetes.io/name=gateway-service --previous`: No previous terminated container (`RESTARTS=0`).
    - `kubectl -n ticketing logs -l app.kubernetes.io/name=gateway-service`: `GatewayServiceApplication` started at `2026-12-06T11:55:42.511Z`; at the exact preflight timestamp `2026-12-06T11:58:58.928Z` (`[boundedElastic-1]`), `RedisReactiveHealthIndicator` logged `Redis health check failed` -> `io.lettuce.core.RedisConnectionException: Unable to connect to redis.ticketing.svc.cluster.local/<unresolved>:6379` caused by `io.lettuce.core.RedisCommandTimeoutException: Connection initialization timed out after 200 millisecond(s)`. Twenty-five seconds later (`kubectl exec deploy/gateway-service -- wget -qO- http://localhost:8080/actuator/health`), once CoreDNS and the lazy Lettuce Redis connection had warmed, `/actuator/health` returned `HTTP 200 {"status":"UP","groups":["liveness","readiness"]}`.
    - **Root Cause**: `gateway-service` configures a strict `200ms` Redis timeout (for fail-open rate limiting), and its Lettuce client initializes lazily; the very first aggregate `/actuator/health` call right after `make k8s-up` paid the cold CoreDNS lookup + cross-node TCP/Redis handshake inside that `200ms` budget. Note that `/actuator/health/readiness` intentionally excludes Redis and stayed `UP`, while `PreflightExtension` checks the aggregate `/actuator/health` endpoint.
- **Transient `/actuator/health` 503 on `gateway-service` immediately after cold boot**: Because `gateway-service` has no blocking Redis initContainer (deliberate fail-open design) and uses a `200ms` Lettuce timeout, its aggregate `/actuator/health` endpoint (checked by `PreflightExtension.beforeAll`) can report `503 DOWN` on the first cold call right after `make k8s-up` if `RedisReactiveHealthIndicator` triggers lazy connection + DNS resolution exceeding `200ms`.
- **Initial cold boot time**: On a brand-new cluster without cached infra images, `make k8s-up` imports local images and initializes Kafka KRaft + 15 topics + Flyway migrations across 3 databases, taking ~3–6 minutes depending on host CPU load. Subsequent resets (`make k8s-down && K8S_SKIP_BUILD=1 make k8s-up`) are faster because k3d retains imported images.
- **Docker VM limit overcommit warning on 8 GiB laptops**: The sum of local overlay container memory limits (`6,400 MiB`) exceeds `75%` of a `7,937 MiB` Docker VM, producing a preflight warning in `scripts/k8s-cluster.sh`. Actual measured idle usage is ~`2.1 GiB` for the `ticketing` namespace (~`3.8 GiB` total across all 3 k3d nodes).
- **Historical `notification-service` counter reset in `S8`/`S13` during `make e2e-k8s-chaos` (`2026-11-26`)**: An earlier run of `make e2e-k8s-chaos` (`2026-11-26T10:33:45Z`, prior to commit `704c398` which added partition watching, rate-limited missing-topic handling, and partition-assignment readiness) failed invariant `I8` in `S8` and `S13` because `notification-service` in-memory counters reset (`order.confirmed` `sent`: before=41, after=30; `order.cancelled` `sent`: before=9, after=0) while Kafka was stopped for 15s. Controlled outage reproduction via `make k8s-outage-probe` (scaling `statefulset/kafka` to 0 for `15s`, `60s`, and `150s` with 20 `order.confirmed` events per cycle) did **not** reproduce any pod restart across all three durations: all pods remained at `restarts: 0 -> 0` (`UID_CHANGED=False`, `LAST_STATE=none`), `notification-service` stayed at `8Mi–9Mi` memory (128Mi limit), node pressure conditions remained `False`, `readinessProbe` (`/ready`) returned HTTP `503` during outages without triggering `livenessProbe` (`/health`), and metrics monotonically progressed `0 -> 20 -> 40 -> 60` with `lag=0` after each recovery. Classified as Branch E (transient or fixed by the consumer/partition-watch hardening in `704c398`); no service code workaround was invented. **Regression guard**: run `make k8s-outage-guard` (the 60-second variant of `scripts/k8s-outage-probe.sh` that fails non-zero if any non-Kafka pod restarts) after any change to `notification-service` or the Kafka manifests.
