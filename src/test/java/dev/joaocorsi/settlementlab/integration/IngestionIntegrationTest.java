package dev.joaocorsi.settlementlab.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.joaocorsi.settlementlab.SettlementLoadLabApplication;
import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.adapter.out.kafka.KafkaSettlementEventPublisher;
import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

@EnabledIfSystemProperty(named = "lab.integration", matches = "true")
// Includes cold Spring startup; operation-specific deadlines remain shorter.
@Timeout(300)
class IngestionIntegrationTest {
  private final Duration deadline = Duration.ofSeconds(30);

  @ParameterizedTest
  @ValueSource(strings = {"0ms", "30ms"})
  void persistsTheExactSmallManifestAndCommitsItsEndOffset(String transactionHold)
      throws Exception {
    // Given an isolated topic, consumer group and database schema.
    try (var trial = new Trial()) {
      var manifest = new GenerateSettlementManifest().generate(trial.run, 31, 4);
      try (var app = trial.openApp("--settlement.writer.transaction-hold=" + transactionHold)) {
        // When the complete manifest is published and consumed.
        trial.publish(manifest);
        var listener =
            app.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("settlement-ingestion");
        listener.start();

        // Then all canonical fields and the acknowledged input position match.
        trial.awaitCommittedOffset(4);
        assertThat(trial.endOffset()).isEqualTo(4);
        assertThat(trial.readEvents()).containsExactlyElementsOf(manifest);
        assertThat(attempts(app)).isEqualTo(4);
      }
    }
  }

  @Test
  void rollsBackTheInsertWhenTheTransactionHoldTimesOut() throws Exception {
    // Given a fixture delay longer than the SQL timeout and one published event.
    try (var trial = new Trial();
        var app =
            trial.openApp(
                "--settlement.writer.transaction-hold=10s",
                "--spring.jdbc.template.query-timeout=1s")) {
      trial.publish(new GenerateSettlementManifest().generate(trial.run, 31, 1));
      var listener =
          app.getBean(KafkaListenerEndpointRegistry.class)
              .getListenerContainer("settlement-ingestion");

      // When the fixture is interrupted by PostgreSQL statement cancellation.
      listener.start();

      // Then the write is rolled back and Kafka still retains the unacknowledged event.
      await()
          .atMost(deadline)
          .untilAsserted(
              () -> {
                assertThat(attempts(app)).isEqualTo(1);
                assertThat(listener.isRunning()).isFalse();
              });
      assertThat(trial.readEvents()).isEmpty();
      assertThat(trial.endOffset()).isEqualTo(1);
      assertThat(trial.committedOffset()).isNull();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void comparesAdmissionUnderTheSameDatabaseSlowdown(boolean unsafe) throws Exception {
    try (var trial = new Trial();
        var app =
            trial.openApp(
                "--settlement.ingestion.unsafe=" + unsafe,
                "--settlement.writer.transaction-hold=500ms")) {
      var manifest = new GenerateSettlementManifest().generate(new UUID(0L, 31L), 31, 40);
      var listener =
          app.getBean(KafkaListenerEndpointRegistry.class)
              .getListenerContainer("settlement-ingestion");
      var metrics = app.getBean(MeterRegistry.class);
      var poolTimeouts = metrics.get("hikaricp.connections.timeout").counter();
      var activeWrites = metrics.get("settlement.ingestion.writes.active").gauge();
      var peakWrites = metrics.get("settlement.ingestion.writes.peak").gauge();
      trial.publish(manifest);
      listener.start();

      if (unsafe) {
        await().atMost(deadline).untilAsserted(() -> assertThat(listener.isRunning()).isFalse());
        assertThat(poolTimeouts.count()).isPositive();
        assertThat(peakWrites.value()).isGreaterThan(8);
        assertThat(trial.committedOffset()).isNull();
        assertThat(trial.readEvents())
            .isNotEmpty()
            .hasSizeLessThan(manifest.size())
            .isSubsetOf(manifest);
      } else {
        trial.awaitCommittedOffset(manifest.size());
        assertThat(listener.isRunning()).isTrue();
        assertThat(poolTimeouts.count()).isZero();
        assertThat(peakWrites.value()).isBetween(2.0, 8.0);
        assertThat(trial.readEvents()).containsExactlyElementsOf(manifest);
      }
      assertThat(trial.endOffset()).isEqualTo(manifest.size());
      assertThat(activeWrites.value()).isZero();
      assertThat(metrics.get("settlement.ingestion.batch.size").summary().max())
          .isEqualTo(manifest.size());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 8})
  void retainsTheLastSuccessfulOffsetAndReplaysThePartiallyPersistedBatch(int admissionLimit)
      throws Exception {
    // Given an isolated topic, consumer group and database schema.
    try (var trial = new Trial()) {
      var manifest = new GenerateSettlementManifest().generate(trial.run, 31, 4);
      OffsetDateTime firstPartialCommit;
      int duplicatesOnReplay;
      try (var app = trial.openApp("--settlement.ingestion.admission-limit=" + admissionLimit)) {
        var listener =
            app.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer("settlement-ingestion");
        trial.publish(manifest.subList(0, 1));
        listener.start();
        trial.awaitCommittedOffset(1);
        listener.stop();

        // When PostgreSQL rejects sequence 2 in a poll that also contains valid rows.
        trial.jdbc.execute(
            "ALTER TABLE "
                + trial.schema
                + ".received_event "
                + "ADD CONSTRAINT injected_failure CHECK (sequence_number <> 2)");
        trial.publish(manifest.subList(1, 4));
        listener.start();

        await()
            .atMost(deadline)
            .untilAsserted(
                () -> {
                  assertThat(attempts(app)).isBetween(3.0, 4.0);
                  assertThat(listener.isRunning()).isFalse();
                });
        assertThat(
                app.getBean(MeterRegistry.class)
                    .get("settlement.ingestion.batch.size")
                    .summary()
                    .max())
            .isEqualTo(3);
        // Then the failed batch retains its offset and completed writes.
        assertThat(trial.committedOffset()).isEqualTo(1);
        assertThat(trial.endOffset()).isEqualTo(4);
        var persisted = trial.readEvents();
        assertThat(persisted)
            .contains(manifest.get(0), manifest.get(1))
            .doesNotContain(manifest.get(2))
            .isSubsetOf(manifest);
        if (admissionLimit == 1) {
          assertThat(persisted).containsExactlyElementsOf(manifest.subList(0, 2));
          assertThat(attempts(app)).isEqualTo(3);
        }
        firstPartialCommit = trial.processedAt(1);
        duplicatesOnReplay = persisted.size() - 1;
      }

      // When the dependency is restored and the same group restarts.
      trial.jdbc.execute(
          "ALTER TABLE " + trial.schema + ".received_event DROP CONSTRAINT injected_failure");
      try (var restarted = trial.openApp()) {
        restarted
            .getBean(KafkaListenerEndpointRegistry.class)
            .getListenerContainer("settlement-ingestion")
            .start();

        trial.awaitCommittedOffset(4);
        // Then replay is observable, harmless and complete.
        assertThat(trial.readEvents()).containsExactlyElementsOf(manifest);
        assertThat(trial.processedAt(1)).isEqualTo(firstPartialCommit);
        assertThat(attempts(restarted)).isEqualTo(3);
        assertThat(
                restarted
                    .getBean(MeterRegistry.class)
                    .get("settlement.ingestion.duplicates")
                    .counter()
                    .count())
            .isEqualTo(duplicatesOnReplay);
        assertThat(
                restarted
                    .getBean(MeterRegistry.class)
                    .get("settlement.ingestion.batch.size")
                    .summary()
                    .totalAmount())
            .isEqualTo(3);
      }
    }
  }

  @Test
  void preservesTheFirstPayloadWhileAllowingTheSameEventIdInAnotherRun() throws Exception {
    // Given a report, a conflicting redelivery and a report in another run.
    try (var trial = new Trial();
        var app = trial.openApp()) {
      var original = new GenerateSettlementManifest().generate(trial.run, 31, 1).getFirst();
      var conflicting =
          new SettlementEvent(
              original.runId(),
              original.eventId(),
              "changed-merchant",
              original.settlementWindow(),
              original.sequenceNumber(),
              original.occurredAt(),
              original.producedAt());
      var otherRun =
          new SettlementEvent(
              UUID.randomUUID(),
              original.eventId(),
              "other-run-merchant",
              original.settlementWindow(),
              original.sequenceNumber(),
              original.occurredAt(),
              original.producedAt());

      // When all three deliveries are consumed.
      trial.publish(List.of(original, conflicting, otherRun));
      app.getBean(KafkaListenerEndpointRegistry.class)
          .getListenerContainer("settlement-ingestion")
          .start();

      // Then identity spans run and event, and redelivery never overwrites the first payload.
      trial.awaitCommittedOffset(3);
      assertThat(trial.readEvents()).containsExactlyInAnyOrder(original, otherRun);
      assertThat(attempts(app)).isEqualTo(3);
      assertThat(
              app.getBean(MeterRegistry.class)
                  .get("settlement.ingestion.duplicates")
                  .counter()
                  .count())
          .isEqualTo(1);
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"not-json", "{}"})
  void stopsWithoutAcknowledgingWhenAnInvalidRecordFollowsAValidOne(String invalidPayload)
      throws Exception {
    // Given a successful prefix and a later poll containing a poison record.
    try (var trial = new Trial();
        var app = trial.openApp("--settlement.ingestion.admission-limit=1")) {
      var manifest = new GenerateSettlementManifest().generate(trial.run, 31, 3);
      var listener =
          app.getBean(KafkaListenerEndpointRegistry.class)
              .getListenerContainer("settlement-ingestion");
      trial.publish(manifest.subList(0, 1));
      listener.start();
      trial.awaitCommittedOffset(1);
      listener.stop();
      var json = new SettlementEventJson();
      trial.publishRaw(
          java.util.Arrays.asList(
              json.encode(manifest.get(1)), invalidPayload, json.encode(manifest.get(2))));

      // When the listener reaches malformed JSON, missing required fields or a tombstone.
      listener.start();

      // Then valid earlier work is durable, later work is untouched, and no input is skipped.
      await()
          .atMost(deadline)
          .untilAsserted(
              () -> {
                assertThat(attempts(app)).isEqualTo(3);
                assertThat(listener.isRunning()).isFalse();
              });
      assertThat(trial.readEvents()).containsExactlyElementsOf(manifest.subList(0, 2));
      assertThat(trial.committedOffset()).isEqualTo(1);
      assertThat(trial.endOffset()).isEqualTo(4);
    }
  }

  private double attempts(ConfigurableApplicationContext app) {
    return app.getBean(MeterRegistry.class)
        .get("settlement.ingestion.delivery.attempts")
        .counter()
        .count();
  }

  private final class Trial implements AutoCloseable {
    private final UUID run = UUID.randomUUID();
    private final String schema = "lab_it_" + run.toString().replace("-", "");
    private final String topic = schema + "_events";
    private final String group = schema + "_group";
    private final TopicPartition partition = new TopicPartition(topic, 0);
    private final String brokers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
    private final String dbUrl =
        withParameters(
            env("DB_URL", "jdbc:postgresql://localhost:15432/settlement_lab"),
            "connectTimeout=5&socketTimeout=10");
    private final String dbUser = env("DB_USER", "lab");
    private final String dbPassword = env("DB_PASSWORD", "local-demo-only");
    private final JdbcTemplate jdbc =
        new JdbcTemplate(new DriverManagerDataSource(dbUrl, dbUser, dbPassword));
    private final Admin admin;

    private Trial() {
      jdbc.setQueryTimeout(5);
      admin =
          Admin.create(
              Map.of(
                  AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                  brokers,
                  AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                  5000,
                  AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                  5000));
      try {
        jdbc.execute("CREATE SCHEMA " + schema);
      } catch (RuntimeException failure) {
        admin.close(Duration.ofSeconds(5));
        throw failure;
      }
    }

    ConfigurableApplicationContext openApp(String... overrides) {
      var args =
          new ArrayList<>(
              List.of(
                  "--spring.kafka.bootstrap-servers=" + brokers,
                  "--spring.kafka.consumer.group-id=" + group,
                  "--spring.kafka.listener.auto-startup=false",
                  "--settlement.topic=" + topic,
                  "--spring.datasource.url=" + withParameters(dbUrl, "currentSchema=" + schema),
                  "--spring.datasource.username=" + dbUser,
                  "--spring.datasource.password=" + dbPassword));
      args.addAll(List.of(overrides));
      return new SpringApplicationBuilder(SettlementLoadLabApplication.class)
          .web(WebApplicationType.NONE)
          .run(args.toArray(String[]::new));
    }

    void publish(List<SettlementEvent> manifest) throws Exception {
      try (var producer =
          new KafkaSettlementEventPublisher(brokers, topic, new SettlementEventJson())) {
        producer.publish(manifest);
      }
    }

    void publishRaw(List<String> payloads) throws Exception {
      try (var producer =
          new KafkaProducer<String, String>(
              Map.of("bootstrap.servers", brokers, "acks", "all", "max.block.ms", 10000),
              new StringSerializer(),
              new StringSerializer())) {
        for (var payload : payloads) {
          producer
              .send(new ProducerRecord<>(topic, "synthetic-test", payload))
              .get(10, TimeUnit.SECONDS);
        }
      }
    }

    void awaitCommittedOffset(long expectedOffset) {
      await()
          .atMost(deadline)
          .ignoreExceptionsMatching(
              error ->
                  error instanceof TimeoutException
                      || error instanceof ExecutionException
                          && error.getCause()
                              instanceof org.apache.kafka.common.errors.TimeoutException)
          .untilAsserted(() -> assertThat(committedOffset()).isEqualTo(expectedOffset));
    }

    Long committedOffset() throws Exception {
      var committed =
          admin
              .listConsumerGroupOffsets(group)
              .partitionsToOffsetAndMetadata()
              .get(5, TimeUnit.SECONDS)
              .get(partition);
      return committed == null ? null : committed.offset();
    }

    long endOffset() throws Exception {
      return admin
          .listOffsets(Map.of(partition, OffsetSpec.latest()))
          .partitionResult(partition)
          .get(5, TimeUnit.SECONDS)
          .offset();
    }

    List<SettlementEvent> readEvents() {
      return jdbc.query(
          "SELECT * FROM " + schema + ".received_event ORDER BY sequence_number",
          (rs, row) ->
              new SettlementEvent(
                  rs.getObject("run_id", UUID.class),
                  rs.getObject("event_id", UUID.class),
                  rs.getString("merchant_id"),
                  rs.getString("settlement_window"),
                  rs.getLong("sequence_number"),
                  rs.getObject("occurred_at", OffsetDateTime.class).toInstant(),
                  rs.getObject("produced_at", OffsetDateTime.class).toInstant()));
    }

    OffsetDateTime processedAt(long sequence) {
      return jdbc.queryForObject(
          "SELECT processed_at FROM " + schema + ".received_event WHERE sequence_number = ?",
          OffsetDateTime.class,
          sequence);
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

  private String env(String name, String fallback) {
    return System.getenv().getOrDefault(name, fallback);
  }

  private String withParameters(String url, String parameters) {
    return url + (url.contains("?") ? "&" : "?") + parameters;
  }
}
