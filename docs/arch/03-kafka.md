## 3. Kafka Design

### 3.1 Broker & Cluster Configuration (KRaft Mode)
- **Kafka Version**: Apache Kafka `3.8.0` running in **KRaft mode** (`process.roles=broker,controller`, zero ZooKeeper dependency).
- **Producer Settings (All Java Outbox Pollers)**:
  - `acks=all`
  - `enable.idempotence=true`
  - `max.in.flight.requests.per.connection=5`
  - `retries=2147483647`
  - `compression.type=lz4`
  - `linger.ms=5`
- **Consumer Settings (Java & Go Services)**:
  - `enable.auto.commit=false` (manual offset acknowledgment only after local DB transaction commits or Redis deduplication succeeds)
  - `isolation.level=read_committed`
  - `auto.offset.reset=earliest`
  - `max.poll.records=100`
  - `max.poll.interval.ms=300000`
  - `session.timeout.ms=15000` (15s default; overridable via `ticketing.consumer.session-timeout-ms` in Java and `KAFKA_SESSION_TIMEOUT_MS` in Go; validated between 6,000 and 60,000 ms)
  - `heartbeat.interval.ms=3000` (3s default; overridable via `ticketing.consumer.heartbeat-interval-ms` in Java and `KAFKA_HEARTBEAT_INTERVAL_MS` in Go; validated positive and at most 1/3 of session timeout)
  - `partition.watch.interval.ms=5000` (5s default; overridable via `KAFKA_PARTITION_WATCH_INTERVAL_MS` in Go; validated between 1,000 and 60,000 ms). Enables dynamic partition watching (`WatchPartitionChanges: true`) once the Go consumer starts reading. In `notification-service`, `Consumer.Run` enforces a pre-reader **startup topic gate** (`TopicChecker` querying `Conn.ReadPartitions`) before calling `kafka.NewReader`: unknown topics (`UnknownTopicOrPartition`) and `0`-partition responses wait with interruptible jittered backoff (`1s`–`5s`, `WARN` rate-limited to once per `30s`, stoppable within `< 500ms`) without joining any consumer group. This avoids the upstream `segmentio/kafka-go` `Generation.partitionWatcher` tight rebalance loop when a topic does not exist at startup. While consumers tolerate late topic creation and dynamic partition expansion (`3 -> 6` verified without restart), platform infrastructure (Docker Compose topic creation scripts and Kubernetes `kafka-init` / `wait-for-order-topic`) still ensures topics are provisioned ahead of applications.
  - **Readiness Semantics (`notification-service`)**: Consumer readiness probes (`/ready` and `/health/readiness`) are independent of `kafka-go` log output (`PartitionTrackingLogger` removed) and return HTTP 200 `UP` iff all four conditions hold: (1) process running and not shutting down, (2) startup topic gate passed (`atomic.Bool` set once the topic has `>= 1` partition), (3) Kafka broker connectivity reachable, and (4) Redis reachable. While waiting for the topic gate (or on failure/shutdown), readiness returns HTTP 503 `DOWN` without leaking broker addresses; liveness (`/health`, `/health/liveness`) remains process-only. *Known limitation*: if an already-present topic is deleted while `notification-service` is running, that runtime deletion is not handled specially. *Assumptions & stability*: cluster metadata converges within watch/retry windows; real-container stability runs passed `10/10` (`LateTopicCreation|TopicGate`) and `3/3` (`go vet ./... && go test -count=1 ./...`).
  - **Crash-Recovery Failover Trade-off**: Lowering `session.timeout.ms` from Kafka's default 45 s to 15 s ensures rapid failure detection when a consumer process terminates abruptly (`kill -9`, OOM, host crash), enabling surviving or restarted workers to resume partition consumption in ~16–18 s instead of ~45–48 s. The operational trade-off is increased susceptibility to spurious rebalances during protracted JVM stop-the-world garbage collection pauses or thread stalls exceeding 15 s.
  - **Worst-Case Failover Time**: Session timeout plus rebalance time (`session.timeout.ms` + rebalance protocol duration, typically ~16–18 s total), bounded by the E2E failover budget `FAILOVER_BUDGET = 60 s` (15 s timeout + 45 s margin).

---

### 3.2 Primary Domain Topics Table

All domain events belonging to a reservation/order lifecycle use `reservationId` (which equals `orderId`) as the Kafka message key (`StringSerializer` of the UUID string). This guarantees that all events for a single reservation/order land on the exact same partition and are processed in causal order per consumer group.

| Topic Name | Partitions (Docker Compose) | Partitions (Kubernetes) | Replication Factor (Compose / K8s) | `min.insync.replicas` (Compose / K8s) | Partition Key | Retention (`retention.ms`) | Cleanup Policy | Producer Service | Consumer Services (`group.id`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `inventory.events` | `12` | `24` | `1` / `3` | `1` / `2` | `reservationId` (`orderId`) | `604800000` (7 days) | `delete` | `inventory-service` | `order-service` (`order-service-inventory-cg`) |
| `order.events` | `12` | `24` | `1` / `3` | `1` / `2` | `orderId` (`reservationId`) | `604800000` (7 days) | `delete` | `order-service` | `payment-service` (`payment-service-order-cg`), `notification-service` (`notification-service-order-cg`) |
| `payment.events` | `12` | `24` | `1` / `3` | `1` / `2` | `orderId` (`reservationId`) | `604800000` (7 days) | `delete` | `payment-service` | `inventory-service` (`inventory-service-payment-cg`), `order-service` (`order-service-payment-cg`) |

---

### 3.3 Retry Topics and Dead-Letter Topic (DLT) Convention

Every stateful Java consumer group (`inventory-service`, `order-service`, `payment-service`) is isolated with **2 retry topic levels (`2s` and `10s` backoff)** plus **1 dead-letter topic (DLT)** using the Spring Kafka `@RetryableTopic` naming convention (`RetryTopicNamesProviderFactory` with consumer group qualifier):

- **Retry Level 1 (2,000 ms delay)**: `<topic>-<consumer-group>-retry-0`
- **Retry Level 2 (10,000 ms delay)**: `<topic>-<consumer-group>-retry-1`
- **Dead-Letter Topic**: `<topic>-<consumer-group>-dlt`

#### Spring Kafka `@RetryableTopic` Configuration Contract & `notification-service` Policy
- `attempts = "3"` (1 initial attempt on main topic + 2 retry attempts on `-retry-0` and `-retry-1`)
- `backoff = @Backoff(delay = 2000, multiplier = 5.0)` (produces exact delays of `2000 ms` for `-retry-0` and `10000 ms` for `-retry-1`)
- `autoCreateTopics = "false"` (all main, retry, and DLT topics are provisioned deterministically at startup via `kafka-topics.sh` / Strimzi `KafkaTopic` manifests)
- `dltStrategy = DltStrategy.FAIL_ON_ERROR`
- Non-retryable exceptions (`NonRetryableEventException` — thrown on malformed JSON, missing required envelope fields, unknown `eventType`, unsupported `schemaVersion != 1`, or explicit poison-record rejection) bypass `-retry-0` and `-retry-1` and route directly to `-dlt`; every other exception is retried.
- **Dead-Letter Record Headers**: Every record published to `-dlt` carries the standard Spring Kafka dead-letter diagnostic headers (`KafkaHeaders`):
  - `kafka_dlt-original-topic`
  - `kafka_dlt-original-partition`
  - `kafka_dlt-original-offset`
  - `kafka_dlt-original-timestamp`
  - `kafka_dlt-exception-fqcn`
  - `kafka_dlt-exception-message`
  - `kafka_dlt-exception-stacktrace`
- **No Retry or DLT Topics for `notification-service`**: Because customer notifications are non-critical to saga state convergence, `notification-service` does **not** have `-retry-0`, `-retry-1`, or `-dlt` topics. Delivery semantics and deduplication are governed by a two-phase Redis claim with worker ownership:
  - **Key Format**: `notif:dedup:{consumerGroup}:{eventId}`
  - **Two-Phase Lifecycle**: When an event is consumed, the worker acquires an in-progress claim (`SET key <workerId>:IN_PROGRESS NX EX 60`). Upon successful dispatch, the worker promotes the claim to `"SENT"` with a 7-day TTL (`604800s`) via compare-and-set Lua. If another worker holds `IN_PROGRESS`, the consumer polls every 500ms up to `claimTTL + 5s` until it transitions to `SENT` (duplicate) or expires (re-claimed).
  - **At-Least-Once Delivery Before Exhaustion**: If a delivery attempt fails or the process is gracefully interrupted/cancelled/panics before promotion, the claim is released via compare-and-delete Lua on a fresh context with a 2-second timeout, ensuring the uncommitted event will be retried upon redelivery.
  - **At-Most-Once Delivery After Exhaustion**: When all retry attempts are exhausted, `notification-service` logs the error at `ERROR` level, increments `notification_events_total{outcome="failed"}` and `ticketing_notifications_sent_total{status="FAILED"}`, releases the in-progress claim via compare-and-delete (enabling optional manual redelivery), and commits the Kafka offset without forwarding to any retry or DLT topic.
  - **Residual Crash Risk**: If the process crashes abruptly (e.g. `SIGKILL`, host failure) after a successful send but before promotion to `"SENT"`, the uncommitted Kafka offset will cause redelivery after the 60-second `IN_PROGRESS` TTL expires, potentially dispatching a duplicate notification.

#### Complete Retry & Dead-Letter Topics Table

| Topic Name | Backoff Delay | Partitions (Compose / K8s) | Replication Factor (Compose / K8s) | `min.insync.replicas` (Compose / K8s) | Partition Key | Retention (`retention.ms`) | Producer / Forwarder | Consumer Group |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `inventory.events-order-service-inventory-cg-retry-0` | `2000 ms` (2s) | `12` / `24` | `1` / `3` | `1` / `2` | `reservationId` | `604800000` (7d) | `order-service` | `order-service-inventory-cg-retry-0` |
| `inventory.events-order-service-inventory-cg-retry-1` | `10000 ms` (10s) | `12` / `24` | `1` / `3` | `1` / `2` | `reservationId` | `604800000` (7d) | `order-service` | `order-service-inventory-cg-retry-1` |
| `inventory.events-order-service-inventory-cg-dlt` | None (Terminal) | `3` / `6` | `1` / `3` | `1` / `2` | `reservationId` | `2592000000` (30d) | `order-service` | `order-service-inventory-cg-dlt` |
| `order.events-payment-service-order-cg-retry-0` | `2000 ms` (2s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `payment-service` | `payment-service-order-cg-retry-0` |
| `order.events-payment-service-order-cg-retry-1` | `10000 ms` (10s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `payment-service` | `payment-service-order-cg-retry-1` |
| `order.events-payment-service-order-cg-dlt` | None (Terminal) | `3` / `6` | `1` / `3` | `1` / `2` | `orderId` | `2592000000` (30d) | `payment-service` | `payment-service-order-cg-dlt` |
| `payment.events-inventory-service-payment-cg-retry-0` | `2000 ms` (2s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `inventory-service` | `inventory-service-payment-cg-retry-0` |
| `payment.events-inventory-service-payment-cg-retry-1` | `10000 ms` (10s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `inventory-service` | `inventory-service-payment-cg-retry-1` |
| `payment.events-inventory-service-payment-cg-dlt` | None (Terminal) | `3` / `6` | `1` / `3` | `1` / `2` | `orderId` | `2592000000` (30d) | `inventory-service` | `inventory-service-payment-cg-dlt` |
| `payment.events-order-service-payment-cg-retry-0` | `2000 ms` (2s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `order-service` | `order-service-payment-cg-retry-0` |
| `payment.events-order-service-payment-cg-retry-1` | `10000 ms` (10s) | `12` / `24` | `1` / `3` | `1` / `2` | `orderId` | `604800000` (7d) | `order-service` | `order-service-payment-cg-retry-1` |
| `payment.events-order-service-payment-cg-dlt` | None (Terminal) | `3` / `6` | `1` / `3` | `1` / `2` | `orderId` | `2592000000` (30d) | `order-service` | `order-service-payment-cg-dlt` |

