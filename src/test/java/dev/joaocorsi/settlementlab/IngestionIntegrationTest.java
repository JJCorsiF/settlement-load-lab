package dev.joaocorsi.settlementlab;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@EnabledIfSystemProperty(named = "lab.integration", matches = "true")
// Includes cold Spring startup; operation-specific deadlines remain shorter.
@Timeout(300)
class IngestionIntegrationTest {
    private static final Duration DEADLINE = Duration.ofSeconds(30);

    @Test
    void persistsTheExactSmallManifestAndCommitsItsEndOffset() throws Exception {
        try (var trial = new Trial()) {
            var manifest = SettlementManifest.generate(trial.run, 31, 4);
            try (var app = trial.openApp()) {
                trial.publish(manifest);
                var listener = app.getBean(KafkaListenerEndpointRegistry.class)
                        .getListenerContainer(SettlementBatchListener.ID);
                listener.start();

                await().atMost(DEADLINE).untilAsserted(() ->
                        assertThat(trial.committedOffset()).isEqualTo(trial.endOffset()));
                assertThat(trial.endOffset()).isEqualTo(4);
                assertThat(trial.readEvents()).containsExactlyElementsOf(manifest);
                assertThat(attempts(app)).isEqualTo(4);
            }
        }
    }

    @Test
    void retainsTheLastSuccessfulOffsetAndReplaysThePartiallyPersistedBatch() throws Exception {
        try (var trial = new Trial()) {
            var manifest = SettlementManifest.generate(trial.run, 31, 4);
            OffsetDateTime firstPartialCommit;
            try (var app = trial.openApp()) {
                var listener = app.getBean(KafkaListenerEndpointRegistry.class)
                        .getListenerContainer(SettlementBatchListener.ID);
                trial.publish(manifest.subList(0, 1));
                listener.start();
                await().atMost(DEADLINE).untilAsserted(() -> assertThat(trial.committedOffset()).isEqualTo(1));
                listener.stop();

                // PostgreSQL rejects sequence 2 after sequence 1's auto-commit.
                trial.jdbc.execute("ALTER TABLE " + trial.schema + ".received_event "
                        + "ADD CONSTRAINT injected_failure CHECK (sequence_number <> 2)");
                trial.publish(manifest.subList(1, 4));
                listener.start();

                await().atMost(DEADLINE).untilAsserted(() -> {
                    assertThat(attempts(app)).isEqualTo(3);
                    assertThat(listener.isRunning()).isFalse();
                });
                assertThat(app.getBean(MeterRegistry.class).get("settlement.ingestion.batch.size")
                        .summary().max()).isEqualTo(3);
                assertThat(trial.committedOffset()).isEqualTo(1);
                assertThat(trial.endOffset()).isEqualTo(4);
                assertThat(trial.readEvents()).containsExactlyElementsOf(manifest.subList(0, 2));
                firstPartialCommit = trial.processedAt(1);
            }

            trial.jdbc.execute("ALTER TABLE " + trial.schema + ".received_event DROP CONSTRAINT injected_failure");
            try (var restarted = trial.openApp()) {
                restarted.getBean(KafkaListenerEndpointRegistry.class)
                        .getListenerContainer(SettlementBatchListener.ID).start();

                await().atMost(DEADLINE).untilAsserted(() -> assertThat(trial.committedOffset()).isEqualTo(4));
                assertThat(trial.readEvents()).containsExactlyElementsOf(manifest);
                assertThat(trial.processedAt(1)).isEqualTo(firstPartialCommit);
                assertThat(attempts(restarted)).isEqualTo(3);
                assertThat(restarted.getBean(MeterRegistry.class).get("settlement.ingestion.duplicates")
                        .counter().count()).isEqualTo(1);
                assertThat(restarted.getBean(MeterRegistry.class).get("settlement.ingestion.batch.size")
                        .summary().totalAmount()).isEqualTo(3);
            }
        }
    }

    private static double attempts(ConfigurableApplicationContext app) {
        return app.getBean(MeterRegistry.class).get("settlement.ingestion.delivery.attempts").counter().count();
    }

    private static final class Trial implements AutoCloseable {
        private final UUID run = UUID.randomUUID();
        private final String schema = "lab_it_" + run.toString().replace("-", "");
        private final String topic = schema + "_events";
        private final String group = schema + "_group";
        private final TopicPartition partition = new TopicPartition(topic, 0);
        private final String brokers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
        private final String dbUrl = withParameters(env("DB_URL", "jdbc:postgresql://localhost:15432/settlement_lab"),
                "connectTimeout=5&socketTimeout=10");
        private final String dbUser = env("DB_USER", "lab");
        private final String dbPassword = env("DB_PASSWORD", "local-demo-only");
        private final JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(dbUrl, dbUser, dbPassword));
        private final Admin admin;

        private Trial() {
            jdbc.setQueryTimeout(5);
            admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000,
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000));
            try {
                jdbc.execute("CREATE SCHEMA " + schema);
            } catch (RuntimeException failure) {
                admin.close(Duration.ofSeconds(5));
                throw failure;
            }
        }

        ConfigurableApplicationContext openApp() {
            return new SpringApplicationBuilder(SettlementLoadLabApplication.class)
                    .web(WebApplicationType.NONE)
                    .run("--spring.kafka.bootstrap-servers=" + brokers,
                            "--spring.kafka.consumer.group-id=" + group,
                            "--spring.kafka.listener.auto-startup=false",
                            "--settlement.topic=" + topic,
                            "--spring.datasource.url=" + withParameters(dbUrl, "currentSchema=" + schema),
                            "--spring.datasource.username=" + dbUser,
                            "--spring.datasource.password=" + dbPassword);
        }

        void publish(List<SettlementEvent> manifest) throws Exception {
            try (var producer = new SettlementProducer(brokers, topic)) {
                producer.publish(manifest);
            }
        }

        Long committedOffset() throws Exception {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS).get(partition);
            return committed == null ? null : committed.offset();
        }

        long endOffset() throws Exception {
            return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                    .get(5, TimeUnit.SECONDS).offset();
        }

        List<SettlementEvent> readEvents() {
            return jdbc.query("SELECT * FROM " + schema + ".received_event ORDER BY sequence_number",
                    (rs, row) -> new SettlementEvent(rs.getObject("run_id", UUID.class),
                            rs.getObject("event_id", UUID.class), rs.getString("merchant_id"),
                            rs.getString("settlement_window"), rs.getLong("sequence_number"),
                            rs.getObject("occurred_at", OffsetDateTime.class).toInstant(),
                            rs.getObject("produced_at", OffsetDateTime.class).toInstant()));
        }

        OffsetDateTime processedAt(long sequence) {
            return jdbc.queryForObject("SELECT processed_at FROM " + schema
                    + ".received_event WHERE sequence_number = ?", OffsetDateTime.class, sequence);
        }

        @Override
        public void close() throws Exception {
            try (admin) {
                if (admin.listTopics().names().get(5, TimeUnit.SECONDS).contains(topic)) {
                    admin.deleteTopics(List.of(topic)).all().get(5, TimeUnit.SECONDS);
                }
            } finally {
                jdbc.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private static String env(String name, String fallback) {
        return System.getenv().getOrDefault(name, fallback);
    }

    private static String withParameters(String url, String parameters) {
        return url + (url.contains("?") ? "&" : "?") + parameters;
    }
}
