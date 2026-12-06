package com.ticketing.consumer;

import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Shared singleton Testcontainers for {@code ticketing-consumer} integration tests.
 * Containers stay alive until JVM shutdown (reaped by Testcontainers Ryuk) so Spring
 * {@code ApplicationContext} shutdown always completes cleanly against a live broker and DB.
 */
final class ConsumerTestContainers {

    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.44");
        }
    }

    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.4-alpine"))
                    .withDatabaseName("consumer_test_db")
                    .withUsername("ticketing")
                    .withPassword("ticketing_secret");

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                    .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    private ConsumerTestContainers() {
    }
}
