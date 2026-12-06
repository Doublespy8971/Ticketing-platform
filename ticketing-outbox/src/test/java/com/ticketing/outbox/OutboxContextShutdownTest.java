package com.ticketing.outbox;

import com.ticketing.outbox.autoconfigure.OutboxAutoConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.UserConfigurations;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that closing a Spring ApplicationContext with {@link OutboxAutoConfiguration}
 * enabled cleanly shuts down the non-daemon {@code outbox-poller-} scheduler thread and
 * Kafka producer resources within a bounded timeout.
 */
class OutboxContextShutdownTest {

    @Test
    void closingApplicationContextStopsNonDaemonOutboxAndKafkaThreadsWithinFiveSeconds() throws Exception {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                "spring.application.name", "outbox-shutdown-test",
                "ticketing.outbox.enabled", "true",
                "ticketing.outbox.poll-interval-ms", "60000",
                "ticketing.outbox.send-timeout", "1s"
        )));
        context.register(TestConfig.class, OutboxAutoConfiguration.class);
        context.refresh();

        // Trigger the scheduler so the non-daemon outbox-poller- thread is created before shutdown
        ThreadPoolTaskScheduler scheduler = context.getBean("ticketingOutboxScheduler", ThreadPoolTaskScheduler.class);
        scheduler.submit(() -> { }).get();

        assertThat(findLingeringNonDaemonServiceThreads())
                .as("Expected non-daemon outbox-poller thread to be active prior to context.close()")
                .anyMatch(name -> name.startsWith("outbox-poller-"));

        context.close();

        List<String> lingering = awaitNoLingeringThreads(Duration.ofSeconds(5));
        assertThat(lingering)
                .as("No non-daemon Kafka/outbox service threads should remain after context.close()")
                .isEmpty();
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
                .filter(OutboxContextShutdownTest::isManagedServiceThread)
                .sorted()
                .toList();
    }

    private static boolean isManagedServiceThread(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.startsWith("outbox-poller-")
                || lower.contains("kafka")
                || lower.startsWith("expiry-sweeper-")
                || lower.startsWith("consumer-retry-backoff-")
                || lower.startsWith("consumer-cleanup-");
    }

    @Configuration(proxyBeanMethods = false)
    static class TestConfig {

        @Bean
        DataSource dataSource() {
            return new DriverManagerDataSource("jdbc:postgresql://localhost:5432/unused");
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean(destroyMethod = "destroy")
        DefaultKafkaProducerFactory<String, String> producerFactory() {
            return new DefaultKafkaProducerFactory<>(OutboxProducerProperties.defaults("localhost:9092"));
        }

        @Bean
        KafkaOperations<String, String> kafkaOperations(DefaultKafkaProducerFactory<String, String> producerFactory) {
            return new KafkaTemplate<>(producerFactory);
        }
    }
}
