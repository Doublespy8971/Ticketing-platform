package com.ticketing.inventory;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Duration;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that closing the full {@link InventoryServiceApplication} Spring context with
 * Kafka consumers, the transactional outbox poller, and the expiry sweeper all enabled
 * leaves zero non-daemon Kafka/outbox/sweeper service threads alive within 5 seconds.
 */
class InventoryContextShutdownTest {

    @Test
    void closingApplicationContextStopsAllNonDaemonKafkaOutboxAndSweeperThreadsWithinFiveSeconds() throws Exception {
        PostgreSQLContainer<?> postgres = InventoryTestContainers.postgres();
        GenericContainer<?> redis = InventoryTestContainers.redis();
        KafkaContainer kafka = InventoryTestContainers.kafka();
        InventoryTestContainers.ensureTopicsProvisioned();

        ConfigurableApplicationContext context = new SpringApplicationBuilder(InventoryServiceApplication.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.data.redis.host=" + redis.getHost(),
                        "--spring.data.redis.port=" + redis.getMappedPort(6379),
                        "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "--spring.kafka.listener.auto-startup=true",
                        "--ticketing.outbox.enabled=true",
                        "--ticketing.outbox.poll-interval-ms=60000",
                        "--ticketing.sweeper.enabled=true"
                );

        try {
            // Ensure the outbox scheduler thread has spawned before shutdown
            ThreadPoolTaskScheduler outboxScheduler = context.getBean("ticketingOutboxScheduler", ThreadPoolTaskScheduler.class);
            outboxScheduler.submit(() -> { }).get();

            List<String> activeBefore = awaitAtLeastOneServiceThread(Duration.ofSeconds(5));
            assertThat(activeBefore)
                    .as("Expected active non-daemon Kafka/outbox service threads prior to context.close()")
                    .isNotEmpty();
        } finally {
            context.close();
        }

        List<String> lingering = awaitNoLingeringThreads(Duration.ofSeconds(5));
        assertThat(lingering)
                .as("No non-daemon Kafka/outbox/sweeper service threads should remain after context.close()")
                .isEmpty();
    }

    private static List<String> awaitAtLeastOneServiceThread(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        List<String> active = findLingeringNonDaemonServiceThreads();
        while (active.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50);
            active = findLingeringNonDaemonServiceThreads();
        }
        return active;
    }

    private static List<String> awaitNoLingeringThreads(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        List<String> lingering = findLingeringNonDaemonServiceThreads();
        while (!lingering.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50);
            lingering = findLingeringNonDaemonServiceThreads();
        }
        return lingering;
    }

    private static List<String> findLingeringNonDaemonServiceThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .filter(t -> !t.isDaemon())
                .map(Thread::getName)
                .filter(InventoryContextShutdownTest::isManagedServiceThread)
                .sorted()
                .toList();
    }

    private static boolean isManagedServiceThread(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.contains("kafka")
                || lower.startsWith("outbox-poller-")
                || lower.startsWith("expiry-sweeper-")
                || lower.startsWith("consumer-retry-backoff-")
                || lower.startsWith("consumer-cleanup-");
    }
}
