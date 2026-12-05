# Notification Service

`notification-service` is a stateless Go service (HTTP port `8084`) responsible for customer notification delivery in the Ticketing Platform. It consumes order domain events from Apache Kafka and formats and dispatches asynchronous notifications (e.g., email confirmation and cancellation receipts).

---

## 1. Architecture & Responsibilities

- **Stateless Design**: The service has no relational database, schema migrations, or transactional outbox.
- **Kafka Consumer**:
  - Subscribes to topic `order.events`.
  - Consumer group: `notification-service-order-cg`.
  - Isolation level: `read_committed` (`kafka.ReadCommitted`), guaranteeing only committed transactional events are processed.
  - Manual offset commit per message with up to 5 retries.
  - **Partition Watching & Late Topic Tolerance**: Reader is configured with `WatchPartitionChanges: true` and `PartitionWatchInterval: KAFKA_PARTITION_WATCH_INTERVAL_MS` (default 5s). When starting before `order.events` exists, fetch errors are handled without permanent failure, crashing, or non-zero exit; missing-topic warnings are rate-limited to at most once per 30s while continuing interruptible exponential backoff; partition discovery is logged at `INFO`; and consumption resumes automatically as soon as partitions are assigned.
  - **No Retry / Dead-Letter Topics**: In accordance with `docs/arch/03-kafka.md`, the notification consumer does not produce to `-retry-0`, `-retry-1`, or `-dlt` topics.
- **Two-Phase Deduplication with Ownership**:
  - Every consumer process generates a unique random `workerId` (UUIDv4) at startup.
  - **Phase 1 (Claim)**: `SET notif:dedup:{consumerGroup}:{eventId} <workerId>:IN_PROGRESS NX EX 60`.
  - **Phase 2 (Promotion)**: Upon successful send, promoted to `"SENT"` with full 7-day TTL (`604800s`) via compare-and-set Lua script verifying token ownership.
  - **Release on Failure / Exit**: If send fails all retries, or on cancellation, panic, or commit error, the claim is released via compare-and-delete Lua script on a fresh 2-second context.

---

## 2. Event Processing Lifecycle

```
[Kafka Message on order.events]
              │
              ▼
   [Envelope Parsing & Validation]
        ├── Malformed/Invalid? ──► Log WARN (topic/partition/offset, no payload) ──► outcome="invalid" ──► Commit Offset
        └── Unhandled event_type? ───────────────────────────────────────────────► outcome="ignored" ──► Commit Offset
              │
              ▼ (order.confirmed or order.cancelled)
    [Two-Phase Redis Deduplication Claim]
        ├── Claim Succeeds (acquired <workerId>:IN_PROGRESS) ───────────────────┐
        └── Claim Fails (Key already exists)                                    │
              ├── Value is "SENT"? ──────────────────────────────────────────┐  │
              └── Value is "<otherWorker>:IN_PROGRESS"?                      │  │
                    │                                                        │  │
                    ▼                                                        │  │
             [Poll every 500ms up to claimTTL + 5s]                          │  │
                    ├── Becomes "SENT"? ─────────────────────────────────────┤  │
                    ├── Key disappears (expired/released)? ──► Re-claim ─────┼──┘
                    └── Timeout exceeded? ──► Log warning & retry claim      │
                                                                             │
        ┌────────────────────────────────────────────────────────────────────┘
        ▼
   [Duplicate Event] ──► outcome="duplicate" ──► Commit Offset
        │
        ▼ (when claim is owned by this worker)
   [Notification Dispatch (up to 3 attempts with exponential backoff)]
        ├── Success ──► CAS Promotion to "SENT" (7-day TTL) ──► outcome="sent" ──► Commit Offset
        ├── Exit / Interrupted / Cancelled / Panic ──► CAD Release (fresh 2s context)
        └── All 3 Attempts Exhausted
              │
              ▼
   [At-Most-Once Exhaustion Policy]
   1. CAD Release claim from Redis (allows optional manual replay later)
   2. Log ERROR (eventId, eventType, orderId, attempts - NO tokens or PII)
   3. Metric: outcome="failed", reason="failure"
   4. Commit Kafka offset with up to 5 retries
```

---

## 3. Two-Phase Deduplication Strategy & Ownership Scripts

### 3.1 Key Format & Values
- **Key Format**: `notif:dedup:{consumerGroup}:{eventId}`
  - Example: `notif:dedup:notification-service-order-cg:550e8400-e29b-41d4-a716-446655440000`
- **Values & TTLs**:
  - `IN_PROGRESS`: `<workerId>:IN_PROGRESS` (TTL `60s`, configurable via `NOTIFICATION_CLAIM_TTL_SECONDS`).
  - `SENT`: `"SENT"` (TTL 7 days / `604800s`, configurable via `NOTIFICATION_DEDUP_TTL_SECONDS`).

### 3.2 Atomic Lua Scripts
1. **CAS Promotion (`promote_notification.lua`)**:
   Promotes `<workerId>:IN_PROGRESS` to `"SENT"` with 7-day TTL only if the current value matches this worker's token:
   ```lua
   local val = redis.call('GET', KEYS[1])
   if val == ARGV[1] then
       redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[3]))
       return 1
   else
       return 0
   end
   ```
2. **CAD Release (`release_notification.lua`)**:
   Deletes `<workerId>:IN_PROGRESS` only if the current value matches this worker's token, preventing accidental deletion of another worker's in-progress claim:
   ```lua
   local val = redis.call('GET', KEYS[1])
   if val == ARGV[1] then
       return redis.call('DEL', KEYS[1])
   else
       return 0
   end
   ```

---

## 4. Delivery Guarantees & Residual Risks

- **At-Least-Once Delivery Before Exhaustion**: If a message delivery fails before reaching the maximum retry count, or if processing is cancelled or interrupted by shutdown, the in-progress claim is immediately deleted via compare-and-delete on an uncancelled context (2s timeout), guaranteeing that subsequent redeliveries will re-claim and re-try delivery.
- **At-Most-Once Delivery After Exhaustion**: When all 3 delivery attempts are exhausted without success, the in-progress claim is deleted (permitting manual replay), an `ERROR` log is emitted, and the offset is committed to prevent blocking the consumer partition.
- **Residual Crash Risk**: If the consumer process suffers an abrupt, uncatchable crash (`SIGKILL`, host power loss, OOM) after a notification has been successfully transmitted over the network but before the CAS promotion to `"SENT"` completes, the Kafka offset remains uncommitted. When the partition is assigned to another worker, the message will be redelivered. Once the 60-second `IN_PROGRESS` TTL expires, the new worker will re-claim the key and transmit a duplicate notification (at most once).

---

## 5. Fault Tolerance & Operational Hardening

1. **Panic Recovery**: Every message processing cycle is wrapped in a `recover()` block. If a panic occurs, topic, partition, offset, and panic type are logged (never the payload), `outcome="invalid"` is recorded, any held claim is released on a fresh 2-second context with `reason="panic"`, the offset is committed to bypass the poison pill, and the process continues running.
2. **Transient Kafka Errors**:
   - `FetchMessage` errors other than context cancellation do not terminate the loop: the consumer logs a `WARN`, backs off exponentially (500ms to 10s), and resumes fetching.
   - `CommitMessages` retries up to 5 times with exponential backoff (500ms to 10s). If all retries fail, it is safe because the `"SENT"` Redis key prevents duplicate dispatches on redelivery.
3. **Graceful Shutdown & Interruptible Waits**:
   - On `SIGTERM` or `SIGINT`:
     1. Immediately marks `/ready` as not ready (HTTP 503 `DOWN`).
     2. Stops fetching new Kafka messages (`StopFetching()`).
     3. **Interruptible Waits**: Every wait in the consumer loop—including the fetch error backoff (500ms to 10s), the commit retry backoff (500ms to 10s), the claim wait polling loop (up to 65s), and the Redis unavailable backoff (up to 300s)—is immediately interruptible by the stop-fetching channel (`c.stopFetchChan`) and context cancellation (`ctx.Done()`) via `select` over `time.NewTimer`, stopping the timer when interrupted.
     4. If no message is in flight when `StopFetching()` is signaled (even during a 10s transient-error backoff while Kafka is partitioned or down), `Run` returns `nil` within 500 ms.
     5. If a message is in flight, it is allowed to finish sending and commit its offset within the 10-second drain period.
     6. Closes Kafka reader, Redis client, and HTTP server, in that exact order.
   - **Process Exit Codes**:
     - `0` (Success): Emitted upon clean drain completion, including when interrupted during transient error backoff sleeps with no uncommitted in-flight message.
     - `1` (Failure): Emitted only when an in-flight message fails to complete within the 10-second drain timeout (releasing the held in-progress claim with `reason="cancelled"` via fresh 2s context), or on fatal startup/server failure. This cleanly integrates with orchestrator restart policies (`restart: on-failure:5` in Docker Compose).

---

## 6. Metrics & Observability

Exposed at `GET /metrics` in Prometheus exposition format:

| Metric Name | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `notification_events_total` | Counter | `service`, `event_type`, `outcome` (`sent`, `duplicate`, `ignored`, `invalid`, `failed`) | Events processed partitioned by canonical event type and outcome. |
| `notification_send_duration_seconds` | Histogram | `service` | Duration of external notification send attempts. |
| `notification_dedup_redis_errors_total` | Counter | `service` | Total Redis errors encountered during deduplication claims or releases. |
| `notification_claim_wait_total` | Counter | `service` | Total times a worker waited on an in-progress deduplication claim held by another worker. |
| `notification_claim_release_total` | Counter | `service`, `reason` (`failure`, `cancelled`, `panic`, `commit_error`) | Total deduplication claims released before promotion partitioned by reason. |
| `ticketing_notifications_sent_total` | Counter | `service`, `event_type`, `status` (`SENT`, `DEDUPLICATED`, `FAILED`) | Cross-service notification count partitioned by event type and status. |

### Health Endpoints & Startup Topic Gate

- **Startup Topic Gate (`Consumer.Run`)**:
  - Before calling `kafka.NewReader`, `Consumer.Run` queries broker metadata via `TopicChecker` (`KafkaTopicChecker` using `Conn.ReadPartitions`) until `KAFKA_TOPIC` exists with at least `1` partition.
  - While waiting, no consumer group is joined (preventing the `segmentio/kafka-go` `Generation.partitionWatcher` tight rebalance loop when a topic is missing at startup).
  - Unknown topic (`UnknownTopicOrPartition`) or `0` partitions are treated as not ready yet (not an error); transient check errors are retried with the same interruptible exponential backoff (`1s` to `5s` with bounded jitter). Missing-topic `WARN` logs are rate-limited to at most once every `30s` and never leak broker addresses. `StopFetching()` / context cancellation interrupts the wait within `< 500ms`.
  - Once the topic exists with `>= 1` partition, an atomic `topicReady` flag is set and `ReaderFactory` creates `kafka.Reader` with `WatchPartitionChanges: true` and `PartitionWatchInterval: KAFKA_PARTITION_WATCH_INTERVAL_MS`.
- **Liveness**: `GET /health` and `GET /health/liveness`
  - Process-only check; returns HTTP 200 `{"status":"UP"}`.
- **Readiness**: `GET /ready` and `GET /health/readiness`
  - Ready iff all four conditions hold: (1) process is running and not shutting down, (2) the startup topic gate has passed (`topicReady` atomic flag — independent of `kafka-go` log output), (3) Kafka brokers are reachable via `NewKafkaReadinessCheck`, and (4) Redis responds to `PING`.
  - Returns HTTP 503 `{"status":"DOWN","kafka":...,"redis":...}` (generic body, never leaking internal broker addresses or hostnames) while the topic gate waits, during dependency outages, or during graceful shutdown.

---

## 7. Configuration Reference

All configuration is provided via environment variables with defaults for local development:

| Variable | Default Value | Description |
| :--- | :--- | :--- |
| `SERVER_PORT` | `8084` | HTTP listening port for health and metrics endpoints. |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Kafka broker bootstrap list (comma-separated). |
| `KAFKA_TOPIC` | `order.events` | Source topic for order domain events. |
| `KAFKA_CONSUMER_GROUP` | `notification-service-order-cg` | Kafka consumer group name. |
| `REDIS_HOST` | `localhost` | Redis server hostname. |
| `REDIS_PORT` | `6379` | Redis server port. |
| `REDIS_PASSWORD` | *(empty)* | Optional Redis password (never logged). |
| `REDIS_DB` | `0` | Redis logical database index (integer >= 0). |
| `REDIS_TLS_ENABLED` | `false` | Enable TLS encryption on Redis connections. |
| `NOTIFICATION_CLAIM_TTL_SECONDS` | `60` | In-progress deduplication claim TTL in seconds (must exceed worst-case send duration). |
| `NOTIFICATION_DEDUP_TTL_SECONDS` | `604800` | Full retention TTL (7 days) for `"SENT"` deduplication keys. |
| `NOTIFICATION_SENDER_MAX_ATTEMPTS` | `3` | Maximum notification dispatch attempts per event. |
| `NOTIFICATION_SENDER_INITIAL_BACKOFF_MS` | `200` | Initial backoff delay between dispatch attempts in ms. |
| `NOTIFICATION_SENDER_MAX_BACKOFF_MS` | `800` | Maximum backoff delay between dispatch attempts in ms. |
| `NOTIFICATION_SENDER_TIMEOUT_MS` | `5000` | Timeout per send attempt in ms. |
| `REDIS_MAX_POLL_INTERVAL_MS` | `300000` | Maximum polling duration when Redis is unavailable (5 minutes). |
| `KAFKA_SESSION_TIMEOUT_MS` | `15000` | Kafka consumer session timeout in ms (between 6,000 and 60,000 ms, default 15s). |
| `KAFKA_HEARTBEAT_INTERVAL_MS` | `3000` | Kafka consumer heartbeat interval in ms (positive, at most 1/3 of session timeout, default 3s). |
| `KAFKA_PARTITION_WATCH_INTERVAL_MS` | `5000` | Interval in ms between partition checks to discover dynamically created topics/partitions (between 1000 and 60000 ms, default 5s). |

---

## 8. Build & Verification

### Running Locally
```bash
make run-notification
```

### Docker Build & Run

#### Multi-Stage Distroless Image
The container image uses a multi-stage build:
1. **Builder**: Pinned `golang:1.23.2-alpine`, producing a static binary (`CGO_ENABLED=0`) with symbol/DWARF tables stripped (`-ldflags="-s -w"`).
2. **Runtime**: Hardened Google Distroless static runtime (`gcr.io/distroless/static-debian12:nonroot`) pinned by multi-arch index digest (`sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab`). Contains zero shell, package manager, or unnecessary utilities. Runs as unprivileged user `nonroot:nonroot` (UID/GID 65532:65532).
3. **Health Check**: Configured with exec form `CMD ["/notification-service", "-healthcheck"]` probing `http://127.0.0.1:8084/health` with a 2-second timeout, exiting 0 when status is `UP` and 1 otherwise.

#### Building the Image
```bash
docker build -t ticketing/notification-service:latest -f notification-service/Dockerfile notification-service
```

#### Running the Container
Connect to the shared Docker network where Kafka and Redis are reachable:
```bash
docker run -d \
  --name notification-service \
  --network ticketing-net \
  -p 8084:8084 \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e KAFKA_TOPIC=order.events \
  -e KAFKA_CONSUMER_GROUP=notification-service-order-cg \
  -e REDIS_HOST=redis \
  -e REDIS_PORT=6379 \
  -e SERVER_PORT=8084 \
  ticketing/notification-service:latest
```

#### Verifying Container Health
```bash
# Check container status and Docker HEALTHCHECK output
docker inspect --format='{{json .State.Health}}' notification-service | jq .

# Direct probe via binary healthcheck flag
docker exec notification-service /notification-service -healthcheck
```

### Running Tests
```bash
cd notification-service
go test -v ./...
```

### Live Smoke Test
With the supporting infrastructure running (`make infra-up`):
```bash
make smoke-notification
```

### Kubernetes Outage Regression Guard
Run `make k8s-outage-guard` after any changes to `notification-service` or the Kafka manifests (requires `make k8s-up` and `make k8s-forward`):
```bash
make k8s-outage-guard
```
This runs the 60-second variant of `scripts/k8s-outage-probe.sh` (`OUTAGE_DURATIONS=60 FAIL_ON_RESTART=1`), stops `statefulset/kafka` for 60s, produces 20 `order.confirmed` events upon broker recovery, verifies lag reaches 0 and readiness recovers, and fails non-zero if any non-Kafka pod restarts.

---

## 9. Broker Outage Behavior (Measured on Kubernetes)

Controlled outage behavior measured via `make k8s-outage-probe` (scaling `statefulset/kafka` to `0` for `15s`, `60s`, and `150s` and producing 20 `order.confirmed` events to `order.events` after broker recovery):

- **During a `15s`, `60s`, or `150s` Kafka broker outage**:
  - `notification-service` does **not** exit or crash. `FetchMessage` dial/connection errors are logged at `WARN` (`"Transient Kafka fetch error, backing off"`) with exponential backoff capped at `10s` (`500ms -> 1s -> 2s -> 4s -> 8s -> 10s`), continuing across the full 150s outage window.
  - `/ready` returns HTTP `503 DOWN` (`Readiness probe failed: HTTP probe failed with statuscode: 503` recorded in Kubernetes pod events), removing the pod from Service endpoints while leaving `/health` (livenessProbe) returning HTTP `200 UP` so Kubernetes does **not** restart the pod.
  - Measured memory usage remained `8Mi`–`9Mi` (under the `64Mi` request / `128Mi` limit), with zero OOM or node pressure events (`MemoryPressure=False`, `DiskPressure=False`, `PIDPressure=False`).
  - As soon as `kafka-0` returns, `kafka-go` re-discovers and re-subscribes all 12 partitions of `order.events` (`"Discovered and assigned partitions for Kafka topic"`), `/ready` flips back to HTTP `200 UP`, consumer group `notification-service-order-cg` converges to `12` active partition assignments with `lag=0`, and in-memory metrics remain strictly monotonic (`0 -> 20 -> 40 -> 60` `order.confirmed` `sent` events across the three cycles, `0 -> 0` pod restarts).

---

## 10. Known Issues

- **Startup Topic Gate & `kafka-go` Partition Watcher**:
  - **Library Limitation**: In `segmentio/kafka-go`, creating `kafka.NewReader` with `GroupID` and `WatchPartitionChanges: true` before the subscribed topic exists causes `Generation.partitionWatcher` to exit on `UnknownTopicOrPartition` before entering its watch ticker, driving `ConsumerGroup.run()` through unthrottled rebalance generations and intermittent stalls. Deferring `kafka.Reader` creation behind the startup topic gate avoids joining the consumer group while the topic is absent.
  - **Known Limitation (Runtime Topic Deletion)**: Once the startup topic gate passes and `kafka.Reader` starts, deleting the topic while the service is running is not handled specially (fetch errors back off exponentially without resetting the startup gate or forcing a restart).
  - **Assumptions**: Broker metadata for newly created or expanded topics converges across brokers within the retry/watch intervals; `notification-service` subscribes to a single topic (`KAFKA_TOPIC`); Compose scripts and the Kubernetes `wait-for-order-topic` `initContainer` remain active as infrastructure-level guards.
  - **Stability Evidence (Measured with Real Kafka/Redis Testcontainers)**:
    - Targeted gate/late-topic tests (`go test -count=1 -run 'LateTopicCreation|TopicGate' ./...`): `10/10` consecutive passes (`56.77s`–`63.76s` per run), confirming zero consumer group registration during a `20s` missing-topic wait and clean stop within `< 500ms`.
    - Live partition expansion (`TestRealInfra_PartitionExpansion_ThreeToSixPartitions`, `3 -> 6` via Kafka `CreatePartitions` without restart): `PASS` (`27.30s`), consuming events from newly added partitions `3..5` with zero lag and exact-once delivery.
    - Full package check + suite (`go vet ./... && go test -count=1 ./...`): `3/3` consecutive passes (`140.06s`, `153.92s`, `140.06s`).

- **Historical `S8`/`S13` `I8` counter reset during an earlier `make e2e-k8s-chaos` run (`2026-11-26T10:33:45Z`)**:
  - **Symptom**: Scenarios `S8` (15s Kafka stop) and `S13` failed invariant `I8` because `notification-service` in-memory Prometheus counters reset (`order.confirmed` `sent`: before=41, after=30; `order.cancelled` `sent`: before=9, after=0) while Kafka was stopped for 15s, indicating the pod restarted during that outage run.
  - **Root-Cause Classification (Branch E)**: That failure occurred prior to commit `704c398` (partition watching, missing-topic warning rate-limiting, and partition-assignment readiness). Controlled reproduction on the current codebase (`make k8s-outage-probe` for `15s`, `60s`, and `150s` with 20 events per cycle) produced **zero** restarts (`0 -> 0`, `UID_CHANGED=False`, `LAST_STATE=none`) across all pods and all three durations. Because no restart reproduces under controlled outage testing, no workaround was added to the service; `make k8s-outage-guard` is in place as the regression check after changes to `notification-service` or Kafka manifests.
