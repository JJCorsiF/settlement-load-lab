package dev.joaocorsi.settlementlab.adapter.out.metrics;

import dev.joaocorsi.settlementlab.application.port.SettlementRunProbe;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public final class SettlementRunReadings implements SettlementRunProbe {
  private final Admin kafka;
  private final Connection observer;
  private final HttpClient http;
  private final URI actuator;
  private final TopicPartition partition;
  private final Duration timeout = Duration.ofSeconds(5);
  private final JsonMapper json = JsonMapper.builder().build();

  public SettlementRunReadings(
      Admin kafka, Connection observer, HttpClient http, URI actuator, String topic) {
    this.kafka = kafka;
    this.observer = observer;
    this.http = http;
    this.actuator = actuator;
    this.partition = new TopicPartition(topic, 0);
  }

  @Override
  public Reading read(UUID run, String group) throws Exception {
    long start = offset(OffsetSpec.earliest());
    Long committed = committedOffset(group);
    long end = offset(OffsetSpec.latest());
    long position = committed == null ? start : committed;
    if (position < start || position > end) {
      throw new IllegalStateException("Consumer position is outside the observed Kafka log");
    }

    long durableRows;
    try (var count =
        observer.prepareStatement("SELECT count(*) FROM received_event WHERE run_id = ?")) {
      count.setQueryTimeout(Math.toIntExact(timeout.toSeconds()));
      count.setObject(1, run);
      try (var rows = count.executeQuery()) {
        if (!rows.next()) {
          throw new SQLException("PostgreSQL returned no durable row count");
        }
        durableRows = rows.getLong(1);
      }
    }
    var acquire = meter("hikaricp.connections.acquire");
    return new Reading(
        start,
        end,
        committed,
        end - position,
        durableRows,
        value(meter("hikaricp.connections.active"), "VALUE"),
        value(meter("hikaricp.connections.pending"), "VALUE"),
        value(meter("hikaricp.connections.timeout"), "COUNT"),
        value(acquire, "COUNT"),
        value(acquire, "TOTAL_TIME"),
        value(meter("settlement.ingestion.batch.size"), "MAX"),
        value(meter("settlement.ingestion.writes.active"), "VALUE"));
  }

  private long offset(OffsetSpec spec) throws Exception {
    return kafka
        .listOffsets(Map.of(partition, spec))
        .partitionResult(partition)
        .get(timeout.toMillis(), TimeUnit.MILLISECONDS)
        .offset();
  }

  private Long committedOffset(String group) throws Exception {
    try {
      var watermark =
          kafka
              .listConsumerGroupOffsets(group)
              .partitionsToOffsetAndMetadata()
              .get(timeout.toMillis(), TimeUnit.MILLISECONDS)
              .get(partition);
      return watermark == null ? null : watermark.offset();
    } catch (ExecutionException failure) {
      if (failure.getCause() instanceof GroupIdNotFoundException) {
        return null;
      }
      throw failure;
    }
  }

  private JsonNode meter(String name) throws IOException, InterruptedException {
    var request =
        HttpRequest.newBuilder(actuator.resolve("metrics/" + name)).timeout(timeout).GET().build();
    var response = http.send(request, HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200) {
      throw new IOException("Actuator metric " + name + " returned HTTP " + response.statusCode());
    }
    return json.readTree(response.body()).required("measurements");
  }

  private double value(JsonNode readings, String statistic) throws IOException {
    for (var sample : readings) {
      var value = sample.required("value");
      if (statistic.equals(sample.required("statistic").asString())
          && value.isNumber()
          && Double.isFinite(value.doubleValue())) {
        return value.doubleValue();
      }
    }
    throw new IOException("Actuator response lacks a finite " + statistic + " measurement");
  }
}
