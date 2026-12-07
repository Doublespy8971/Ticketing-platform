package com.ticketing.payment;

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
 * Shared singleton Testcontainers for {@code payment-service} integration tests.
 * Containers stay alive until JVM exit (reaped by Testcontainers Ryuk) so Spring
 * {@code ApplicationContext} shutdown always completes cleanly against live Postgres
 * and Kafka instances.
 */
final class PaymentTestContainers {

    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.44");
        }
    }

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.4-alpine"))
                    .withDatabaseName("payment_test_db")
                    .withUsername("ticketing")
                    .withPassword("ticketing_secret");

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                    .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    private static volatile boolean topicsProvisioned;

    private PaymentTestContainers() {
    }

    static synchronized PostgreSQLContainer<?> postgres() {
        if (!POSTGRES.isRunning()) {
            POSTGRES.start();
        }
        return POSTGRES;
    }

    static synchronized KafkaContainer kafka() {
        if (!KAFKA.isRunning()) {
            KAFKA.start();
        }
        return KAFKA;
    }

    static synchronized void ensureTopicsProvisioned() {
        if (topicsProvisioned) {
            return;
        }
        String cg = TicketingRetryTopicNamesProviderFactory.PAYMENT_SERVICE_ORDER_CG;
        List<NewTopic> desired = List.of(
                new NewTopic(Topics.ORDER_EVENTS, 6, (short) 1),
                new NewTopic(Topics.ORDER_EVENTS + "-" + cg + "-retry-0", 6, (short) 1),
                new NewTopic(Topics.ORDER_EVENTS + "-" + cg + "-retry-1", 6, (short) 1),
                new NewTopic(Topics.ORDER_EVENTS + "-" + cg + "-dlt", 3, (short) 1),
                new NewTopic(Topics.PAYMENT_EVENTS, 6, (short) 1)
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
            throw new IllegalStateException("Failed to create Kafka topics for payment-service tests", ex);
        }
    }
}
