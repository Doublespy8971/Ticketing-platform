package com.ticketing.consumer;

import com.ticketing.common.messaging.Topics;
import com.ticketing.consumer.autoconfigure.ConsumerAutoConfiguration;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that closing a Spring ApplicationContext configured with {@link ConsumerAutoConfiguration}
 * and active Kafka listener containers stops all non-daemon Kafka/consumer service threads cleanly
 * within 5 seconds against a live broker.
 */
class ConsumerContextShutdownTest {

    private static final String GROUP = "order-service-payment-cg";

    @Test
    void closingApplicationContextStopsAllNonDaemonKafkaAndConsumerThreadsWithinFiveSeconds() throws Exception {
        ensureTopicsExist();

        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                "spring.kafka.bootstrap-servers", ConsumerTestContainers.KAFKA.getBootstrapServers(),
                "spring.application.name", "order-service",
                "ticketing.consumer.cleanup.batch-size", "2",
                "ticketing.consumer.cleanup.retention-hours", "192"
        )));
        context.register(ShutdownTestConfig.class);
        context.refresh();
        context.start();

        KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
        assertThat(registry.getListenerContainers()).isNotEmpty();

        // Confirm at least one non-daemon Spring Kafka listener thread is active before shutdown
        List<String> activeBefore = awaitAtLeastOneServiceThread(Duration.ofSeconds(5));
        assertThat(activeBefore)
                .as("Expected active non-daemon Kafka listener container threads prior to context.close()")
                .isNotEmpty();

        context.close();

        List<String> lingering = awaitNoLingeringThreads(Duration.ofSeconds(5));
        assertThat(lingering)
                .as("No non-daemon Kafka/outbox/consumer service threads should remain after context.close()")
                .isEmpty();
    }

    private static void ensureTopicsExist() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, ConsumerTestContainers.KAFKA.getBootstrapServers()))) {
            Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            List<NewTopic> missing = List.of(
                            new NewTopic(Topics.PAYMENT_EVENTS, 12, (short) 1),
                            new NewTopic(Topics.PAYMENT_EVENTS + "-" + GROUP + "-retry-0", 12, (short) 1),
                            new NewTopic(Topics.PAYMENT_EVENTS + "-" + GROUP + "-retry-1", 12, (short) 1),
                            new NewTopic(Topics.PAYMENT_EVENTS + "-" + GROUP + "-dlt", 3, (short) 1)
                    ).stream()
                    .filter(t -> !existing.contains(t.name()))
                    .toList();
            if (!missing.isEmpty()) {
                admin.createTopics(missing).all().get(15, TimeUnit.SECONDS);
            }
        }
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
                .filter(ConsumerContextShutdownTest::isManagedServiceThread)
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

    @Configuration(proxyBeanMethods = false)
    @Import({ConsumerAutoConfiguration.class, KafkaAutoConfiguration.class})
    static class ShutdownTestConfig {

        @Bean(destroyMethod = "close")
        HikariDataSource dataSource() {
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(ConsumerTestContainers.POSTGRES.getJdbcUrl());
            config.setUsername(ConsumerTestContainers.POSTGRES.getUsername());
            config.setPassword(ConsumerTestContainers.POSTGRES.getPassword());
            config.setMaximumPoolSize(4);
            HikariDataSource ds = new HikariDataSource(config);
            new ResourceDatabasePopulator(new ClassPathResource("db/consumer/processed_events.sql")).execute(ds);
            return ds;
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        NoopListener noopListener() {
            return new NoopListener();
        }
    }

    static class NoopListener {
        @KafkaListener(topics = Topics.PAYMENT_EVENTS, groupId = GROUP)
        public void onEvent(String payload) {
            // No-op listener used strictly to exercise container lifecycle shutdown
        }
    }
}
