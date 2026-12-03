package dev.joaocorsi.settlementlab.bootstrap;

import dev.joaocorsi.settlementlab.adapter.in.cli.SettlementSampleCommand;
import dev.joaocorsi.settlementlab.adapter.out.metrics.SettlementRunReadings;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;

public final class SettlementSampling {
  public void run(String[] args, Map<String, String> environment, String brokers, String topic)
      throws Exception {
    var command = new SettlementSampleCommand();
    var request = command.request(args);
    var actuator =
        URI.create(
            environment.getOrDefault(
                "SETTLEMENT_ACTUATOR_URL", "http://localhost:18080/actuator/"));
    if (!actuator.getPath().endsWith("/")) {
      throw new IllegalArgumentException("SETTLEMENT_ACTUATOR_URL must end with /");
    }
    try (var kafka =
            Admin.create(
                Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                    brokers,
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                    5000,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                    5000));
        var observer = connect(environment);
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      var partitions =
          kafka
              .describeTopics(List.of(topic))
              .topicNameValues()
              .get(topic)
              .get(5, TimeUnit.SECONDS)
              .partitions();
      if (partitions.size() != 1 || partitions.getFirst().partition() != 0) {
        throw new IllegalArgumentException("Sampling requires a single-partition topic");
      }
      var readings = new SettlementRunReadings(kafka, observer, http, actuator, topic);
      try (var file =
              Files.newOutputStream(
                  request.path(), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
          var output = new PrintStream(file, true, StandardCharsets.UTF_8)) {
        command.run(request, readings, output);
      }
    }
  }

  private Connection connect(Map<String, String> environment) throws SQLException {
    var url =
        environment.getOrDefault("DB_URL", "jdbc:postgresql://localhost:15432/settlement_lab");
    var properties = new Properties();
    properties.setProperty("user", environment.getOrDefault("DB_USER", "lab"));
    properties.setProperty("password", environment.getOrDefault("DB_PASSWORD", "local-demo-only"));
    properties.setProperty("connectTimeout", "5");
    properties.setProperty("socketTimeout", "5");
    return DriverManager.getConnection(url, properties);
  }
}
