package com.ticketing.inventory;

import com.ticketing.common.messaging.Topics;
import com.ticketing.consumer.TicketingRetryTopicNamesProviderFactory;
import com.ticketing.inventory.service.PaymentEventService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Shared singleton Testcontainers for {@code inventory-service} integration tests.
 * Containers stay alive until JVM exit (reaped by Testcontainers Ryuk) so Spring
 * {@code ApplicationContext} shutdown always completes cleanly against live Postgres,
 * Redis, and Kafka instances without triggering reconnect loops or Surefire fork kills.
 */
public final class InventoryTestContainers {

    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.44");
        }
    }

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.4-alpine"))
                    .withDatabaseName("inventory_test_db")
                    .withUsername("ticketing")
                    .withPassword("ticketing_secret");

    @SuppressWarnings("resource")
    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4.1-alpine"))
                    .withExposedPorts(6379);

    private static volatile KafkaContainer kafka;
    private static volatile boolean topicsProvisioned;

    private InventoryTestContainers() {
    }

    public static synchronized PostgreSQLContainer<?> postgres() {
        if (!POSTGRES.isRunning()) {
            POSTGRES.start();
        }
        return POSTGRES;
    }

    public static synchronized GenericContainer<?> redis() {
        if (!REDIS.isRunning()) {
            REDIS.start();
        }
        return REDIS;
    }

    public static synchronized KafkaContainer kafka() {
        if (kafka == null) {
            kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                    .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        }
        if (!kafka.isRunning()) {
            kafka.start();
        }
        return kafka;
    }

    public static synchronized void ensureTopicsProvisioned() {
        if (topicsProvisioned) {
            return;
        }
        String bootstrapServers = kafka().getBootstrapServers();
        String retry0 = TicketingRetryTopicNamesProviderFactory.retryTopicName(
                Topics.PAYMENT_EVENTS, PaymentEventService.CONSUMER_GROUP, 0);
        String retry1 = TicketingRetryTopicNamesProviderFactory.retryTopicName(
                Topics.PAYMENT_EVENTS, PaymentEventService.CONSUMER_GROUP, 1);
        String dlt = TicketingRetryTopicNamesProviderFactory.dltTopicName(
                Topics.PAYMENT_EVENTS, PaymentEventService.CONSUMER_GROUP);

        List<NewTopic> desired = List.of(
                new NewTopic(Topics.INVENTORY_EVENTS, 3, (short) 1),
                new NewTopic(Topics.ORDER_EVENTS, 3, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS, 3, (short) 1),
                new NewTopic(retry0, 3, (short) 1),
                new NewTopic(retry1, 3, (short) 1),
                new NewTopic(dlt, 3, (short) 1)
        );
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            List<NewTopic> missing = desired.stream()
                    .filter(t -> !existing.contains(t.name()))
                    .toList();
            if (!missing.isEmpty()) {
                admin.createTopics(missing).all().get(10, TimeUnit.SECONDS);
            }
            topicsProvisioned = true;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to provision Kafka topics for inventory-service tests", e);
        }
    }
}
