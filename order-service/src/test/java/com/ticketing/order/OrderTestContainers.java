package com.ticketing.order;

import com.ticketing.common.messaging.Topics;
import com.ticketing.consumer.TicketingRetryTopicNamesProviderFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Shared singleton Testcontainers for {@code order-service} integration tests.
 * Containers stay alive until JVM exit (reaped by Testcontainers Ryuk) so Spring
 * {@code ApplicationContext} shutdown always completes cleanly against live Postgres
 * and Kafka instances.
 */
public final class OrderTestContainers {

    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.44");
        }
    }

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.4-alpine"))
                    .withDatabaseName("order_test_db")
                    .withUsername("ticketing")
                    .withPassword("ticketing_secret");

    private static volatile KafkaContainer kafka;
    private static volatile boolean topicsProvisioned;

    private OrderTestContainers() {
    }

    public static synchronized PostgreSQLContainer<?> postgres() {
        if (!POSTGRES.isRunning()) {
            POSTGRES.start();
        }
        return POSTGRES;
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
        String inventoryCg = TicketingRetryTopicNamesProviderFactory.ORDER_SERVICE_INVENTORY_CG;
        String paymentCg = TicketingRetryTopicNamesProviderFactory.ORDER_SERVICE_PAYMENT_CG;
        List<NewTopic> desired = List.of(
                new NewTopic(Topics.INVENTORY_EVENTS, 6, (short) 1),
                new NewTopic(Topics.INVENTORY_EVENTS + "-" + inventoryCg + "-retry-0", 6, (short) 1),
                new NewTopic(Topics.INVENTORY_EVENTS + "-" + inventoryCg + "-retry-1", 6, (short) 1),
                new NewTopic(Topics.INVENTORY_EVENTS + "-" + inventoryCg + "-dlt", 3, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS, 6, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS + "-" + paymentCg + "-retry-0", 6, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS + "-" + paymentCg + "-retry-1", 6, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS + "-" + paymentCg + "-dlt", 3, (short) 1),
                new NewTopic(Topics.ORDER_EVENTS, 6, (short) 1)
        );
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers());
        try (AdminClient admin = AdminClient.create(adminProps)) {
            Set<String> existing = admin.listTopics().names().get(15, TimeUnit.SECONDS);
            List<NewTopic> missing = desired.stream()
                    .filter(t -> !existing.contains(t.name()))
                    .toList();
            if (!missing.isEmpty()) {
                admin.createTopics(missing).all().get(30, TimeUnit.SECONDS);
            }
            topicsProvisioned = true;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to create Kafka topics for order-service tests", ex);
        }
    }
}
