package dev.joaocorsi.settlementlab.adapter.in.cli;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

public final class ExperimentCommands {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String WRITER_POOL = "?tag=pool:settlement-writer";

  private ExperimentCommands() {}

  public static int run(String[] args) {
    try {
      return dispatch(args);
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      return 2;
    } catch (Exception failure) {
      System.err.println("Experiment: " + failure.getMessage());
      return 2;
    }
  }

  private static int dispatch(String[] args) throws Exception {
    if (args.length == 0) {
      throw new IllegalArgumentException("An experiment operation is required");
    }
    switch (args[0]) {
      case "verify" -> {
        verifyArguments(args, 3);
        var result = ManifestVerification.compare(path(args, 1), path(args, 2));
        System.out.println(
            JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result.report()));
        return result.exact() ? 0 : 1;
      }
      case "profile" -> {
        verifyArguments(args, 3);
        printProfile(path(args, 1), args[2]);
      }
      case "metadata" -> metadata(args);
      case "override" -> {
        verifyArguments(args, 4);
        override(path(args, 1), path(args, 2), args[3]);
      }
      case "inspect" -> {
        verifyArguments(args, 3);
        inspect(args[1], path(args, 2));
      }
      case "pressure" -> {
        verifyArguments(args, 2);
        write(path(args, 1), hostPressure());
      }
      case "commands" -> commands(args);
      case "writer" -> {
        verifyArguments(args, 2);
        writer(path(args, 1));
      }
      case "diagnostics" -> {
        verifyArguments(args, 2);
        diagnostics(path(args, 1));
      }
      case "summarize" -> {
        verifyArguments(args, 6);
        ComparisonEvidence.summarize(
            path(args, 1), path(args, 2), path(args, 3), Integer.parseInt(args[4]), args[5]);
      }
      case "finish" -> {
        verifyArguments(args, 4);
        return ComparisonEvidence.finish(path(args, 1), path(args, 2), args[3]);
      }
      case "invalid" -> {
        verifyArguments(args, 4);
        invalid(path(args, 1), args[2], args[3]);
      }
      case "inconclusive" -> {
        verifyArguments(args, 3);
        write(
            path(args, 1).resolve("decision.json"),
            Map.of("result", "inconclusive", "reason", args[2]));
      }
      case "digest" -> {
        verifyArguments(args, 2);
        var manifest = path(args, 1);
        System.out.println(hash(manifest) + "  " + manifest.getFileName());
      }
      default -> throw new IllegalArgumentException("Unknown experiment operation " + args[0]);
    }
    return 0;
  }

  private static void verifyArguments(String[] args, int length) {
    if (args.length != length) {
      throw new IllegalArgumentException("Invalid arguments for " + args[0]);
    }
  }

  private static Path path(String[] args, int index) {
    return Path.of(args[index]);
  }

  private static void printProfile(Path file, String mode) throws IOException {
    var profile = JSON.readTree(file);
    if ("comparison".equals(mode) && !profile.required("frozen").asBoolean()) {
      throw new IllegalArgumentException("Calibrate first and commit the frozen profile");
    }
    for (String field : List.of("run", "seed", "phases", "count", "hold")) {
      System.out.println(profile.required(field).asString());
    }
    int fallback =
        profile.required("offer_seconds").asInt()
            + profile.required("recovery_deadline_seconds").asInt()
            + 14;
    System.out.println(profile.path("sample_count").asInt(fallback));
  }

  private static void metadata(String[] args) throws Exception {
    if (args.length < 7) {
      throw new IllegalArgumentException("Missing metadata arguments");
    }
    var directory = path(args, 2);
    var profile = (ObjectNode) JSON.readTree(path(args, 1));
    profile.put("image", args[4]);
    var metadata = new LinkedHashMap<String, Object>();
    if (!args[3].isEmpty()) {
      metadata.put("revision", args[3]);
    }
    metadata.put(
        "application_version", ExperimentCommands.class.getPackage().getImplementationVersion());
    metadata.put("jar_sha256", hash(path(args, 6)));
    metadata.put("command", Arrays.asList(args).subList(7, args.length));
    metadata.put("profile", profile);
    metadata.put("cpu_count", Runtime.getRuntime().availableProcessors());
    metadata.put("host_pressure_before_setup", hostPressure());
    for (String source : List.of("java", "docker")) {
      var log = directory.resolve(source + "-version.log");
      if (Files.isRegularFile(log)) {
        metadata.put(source, Files.readString(log));
      }
    }
    if (!args[5].isEmpty()) {
      metadata.put("runtime_image", args[5]);
    }
    write(directory.resolve("run.json"), metadata);
  }

  private static String hash(Path path) throws Exception {
    var digest = MessageDigest.getInstance("SHA-256");
    try (var source = Files.newInputStream(path)) {
      byte[] block = new byte[8192];
      for (int count; (count = source.read(block)) != -1; ) {
        digest.update(block, 0, count);
      }
    }
    return HexFormat.of().formatHex(digest.digest());
  }

  private static void override(Path destination, Path jar, String runtimeImage) throws IOException {
    var app = new LinkedHashMap<String, Object>();
    app.put("environment", Map.of("MANAGEMENT_HEALTH_DB_ENABLED", "false"));
    if (!runtimeImage.isEmpty()) {
      app.put("image", runtimeImage);
      app.put(
          "volumes",
          List.of(
              Map.of(
                  "type",
                  "bind",
                  "source",
                  jar.toString(),
                  "target",
                  "/app/app.jar",
                  "read_only",
                  true)));
    }
    write(
        destination,
        Map.of(
            "services",
            Map.of(
                "app", app,
                "kafka", Map.of("healthcheck", Map.of("start_period", "180s")),
                "postgres",
                    Map.of(
                        "environment", Map.of("POSTGRES_INITDB_ARGS", "--no-sync"),
                        "healthcheck",
                            Map.of(
                                "start_period",
                                "180s",
                                "test",
                                List.of(
                                    "CMD",
                                    "pg_isready",
                                    "-h",
                                    "127.0.0.1",
                                    "-U",
                                    "lab",
                                    "-d",
                                    "settlement_lab"))))));
  }

  private static void inspect(String phase, Path destination) throws IOException {
    var nodes = JSON.readTree(System.in);
    if (nodes == null || !nodes.isArray() || nodes.size() != 3) {
      throw new IllegalArgumentException("Expected three running trial containers");
    }
    var output = JSON.createArrayNode();
    for (var node : nodes) {
      var row = output.addObject();
      row.set("name", node.required("Name"));
      row.set("restart_count", node.required("RestartCount"));
      if (phase.equals("initial")) {
        row.set("image_id", node.required("Image"));
        row.set("image", node.required("Config").required("Image"));
        row.set("nano_cpus", node.required("HostConfig").required("NanoCpus"));
        row.set("memory_bytes", node.required("HostConfig").required("Memory"));
      } else {
        row.set("running", node.required("State").required("Running"));
        row.set("started_at", node.required("State").required("StartedAt"));
      }
    }
    write(destination, output);
  }

  private static Map<String, String> hostPressure() {
    var pressure = new LinkedHashMap<String, String>();
    for (String resource : List.of("cpu", "io", "memory")) {
      try {
        pressure.put(resource, Files.readString(Path.of("/proc/pressure", resource)).strip());
      } catch (IOException unavailable) {
        pressure.put(resource, null);
      }
    }
    return pressure;
  }

  private static void commands(String[] args) throws IOException {
    var all = Arrays.asList(args);
    var parts = all.subList(2, all.size());
    int first = parts.indexOf("--");
    int second = parts.lastIndexOf("--");
    if (first <= 0 || second <= first + 1 || second == parts.size() - 1) {
      throw new IllegalArgumentException("Expected producer, sampler and Compose commands");
    }
    write(
        path(args, 1),
        Map.of(
            "producer",
            parts.subList(0, first),
            "sampler",
            parts.subList(first + 1, second),
            "compose",
            parts.subList(second + 1, parts.size())));
  }

  private static void writer(Path destination) throws IOException, InterruptedException {
    try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      var measurements = new LinkedHashMap<String, JsonNode>();
      for (var metric :
          Map.of(
                  "peak",
                  "settlement.ingestion.writes.peak",
                  "active",
                  "settlement.ingestion.writes.active",
                  "failures",
                  "settlement.ingestion.writer.failures",
                  "pool_max",
                  "hikaricp.connections.max" + WRITER_POOL)
              .entrySet()) {
        var reading = metric(client, metric.getValue(), Duration.ofSeconds(5));
        var value = reading.required("measurements").required(0).required("value");
        if (!value.isNumber()) {
          throw new IOException("Missing numeric measurement for " + metric.getValue());
        }
        measurements.put(metric.getKey(), value);
      }
      write(destination, measurements);
    }
  }

  private static void diagnostics(Path destination) throws IOException, InterruptedException {
    var reading = new LinkedHashMap<String, Object>();
    reading.put("observed_at", OffsetDateTime.now().toString());
    reading.put("host_pressure", hostPressure());
    try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build()) {
      reading.put(
          "writer_connection_creation",
          metric(client, "hikaricp.connections.creation" + WRITER_POOL, Duration.ofSeconds(1)));
    } catch (IOException | IllegalArgumentException failure) {
      reading.put("writer_connection_creation_error", failure.getMessage());
    }
    Files.writeString(
        destination,
        JSON.writeValueAsString(reading) + "\n",
        StandardOpenOption.CREATE,
        StandardOpenOption.APPEND);
  }

  private static JsonNode metric(HttpClient client, String metric, Duration timeout)
      throws IOException, InterruptedException {
    var request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:18080/actuator/metrics/" + metric))
            .timeout(timeout)
            .build();
    var response = client.send(request, HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200) {
      throw new IOException("HTTP " + response.statusCode() + " for " + metric);
    }
    return JSON.readTree(response.body());
  }

  private static void invalid(Path result, String mode, String reason) throws IOException {
    var row = Files.exists(result) ? (ObjectNode) JSON.readTree(result) : JSON.createObjectNode();
    if (Files.exists(result)) {
      var failures =
          row.has("finalization_failures")
              ? (tools.jackson.databind.node.ArrayNode) row.required("finalization_failures")
              : row.putArray("finalization_failures");
      failures.add(reason);
    } else {
      row.put("reason", reason);
    }
    row.put("status", "invalid");
    row.put("mode", mode);
    write(result, row);
  }

  private static void write(Path output, Object value) throws IOException {
    Files.writeString(
        output, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n");
  }
}
