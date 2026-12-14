package dev.joaocorsi.settlementlab.adapter.in.cli;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;

/** Reads the experiment's captured evidence without starting infrastructure. */
final class ComparisonEvidence {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String LIMITS =
      "Single partition; sampled lag/resources; latency for durable writes only. "
          + "Exact pool peak is established when observed usage reaches the verified Hikari maximum.";

  private ComparisonEvidence() {}

  static Double settledCompletion(List<Map<String, String>> readings, int count, double earliest) {
    int streak = 0;
    Double previous = null;
    Double completion = null;
    for (var row : readings) {
      double observed = timestamp(row.get("observed_at"));
      boolean settled =
          observed >= earliest
              && Long.parseLong(row.get("active_writes")) == 0
              && List.of("end_offset", "committed_offset", "durable_rows").stream()
                  .allMatch(key -> Integer.toString(count).equals(row.get(key)));
      if (!settled) {
        streak = 0;
        completion = null;
      } else {
        if (previous == null || observed - previous < 0.95 || observed - previous > 1.5) {
          streak = 0;
          completion = null;
        }
        if (++streak == 3) {
          completion = observed;
        }
      }
      previous = settled ? observed : null;
    }
    return completion;
  }

  static Map<String, Object> listenerLifecycle(String log) {
    var timeouts = new ArrayList<Map<String, Object>>();
    var matcher =
        Pattern.compile(
                "settlement-writer - Connection is not available, request timed out after (\\d+)ms "
                    + "\\(total=(\\d+), active=(\\d+), idle=(\\d+), waiting=(\\d+)\\)")
            .matcher(log);
    while (matcher.find()) {
      var snapshot = new LinkedHashMap<String, Object>();
      var names = List.of("timeout_ms", "total", "active", "idle", "waiting");
      for (int index = 0; index < names.size(); index++) {
        snapshot.put(names.get(index), Long.parseLong(matcher.group(index + 1)));
      }
      timeouts.add(snapshot);
    }
    return Map.of(
        "assignments", matches(log, "settlement-lab: partitions assigned: \\[(.*?)\\]"),
        "revoked_or_lost",
            matches(log, "settlement-lab: partitions (?:revoked|lost): \\[([^\\]]+)\\]"),
        "stopped",
            Pattern.compile("settlement-lab: Consumer stopped|Stopping container due to an Error")
                .matcher(log)
                .find(),
        "pool_timeout_observations", timeouts);
  }

  static boolean supportsTrial(Map<String, Object> row, Map<String, Object> profile) {
    var listener = object(row.get("listener"));
    if ("bounded".equals(row.get("mode"))) {
      return "complete".equals(row.get("status"))
          && number(row, "writer_timeouts") == 0
          && number(row, "peak_tasks") <= number(profile, "admission_limit")
          && number(row, "configured_pool_max") == number(profile, "pool_limit")
          && row.get("exact_pool_peak") != null
          && number(row, "peak_lag") >= number(profile, "min_peak_lag")
          && number(row, "peak_durable_outstanding") >= number(profile, "min_durable_outstanding")
          && !Boolean.TRUE.equals(listener.get("stopped"))
          && list(listener.get("revoked_or_lost")).isEmpty();
    }
    if (!"incomplete".equals(row.get("status"))) {
      return false;
    }
    boolean saturated =
        list(listener.get("pool_timeout_observations")).stream()
            .map(ComparisonEvidence::object)
            .anyMatch(
                sample ->
                    number(sample, "active") == number(profile, "pool_limit")
                        && number(sample, "idle") == 0
                        && (number(sample, "waiting") > 0
                            || number(row, "max_writer_pending") > 0));
    return saturated
        && number(row, "writer_timeouts") > 0
        && number(row, "failed_writes") > 0
        && number(row, "remaining_rows") > 0
        && number(row, "committed_offset") < number(profile, "count")
        && number(row, "max_poll_sample") > number(profile, "pool_limit")
        && row.get("mean_acquire_ms") != null
        && Boolean.TRUE.equals(listener.get("stopped"));
  }

  static void summarize(
      Path profilePath, Path manifest, Path trial, int producerStatus, String mode)
      throws IOException {
    var profile = read(profilePath);
    Map<String, Object> result;
    try {
      result = summarizeEvidence(profile, manifest, trial, producerStatus, mode);
    } catch (IOException | RuntimeException failure) {
      result = new LinkedHashMap<>();
      result.put("status", "invalid");
      result.put("reason", failure.toString());
    }
    result.put("mode", mode);
    write(trial.resolve("result.json"), result);
  }

  private static Map<String, Object> summarizeEvidence(
      Map<String, Object> profile, Path manifest, Path trial, int producerStatus, String mode)
      throws IOException {
    var raw = Files.readString(trial.resolve("producer.log"));
    var integrity = ManifestVerification.compare(manifest, trial.resolve("durable.jsonl"));
    write(trial.resolve("integrity.json"), integrity.report());
    int count = integrity.expectedIds().size();
    var acknowledgements = new HashMap<Long, long[]>();
    var ack = Pattern.compile("^ACK,(\\d+),(\\d+),(\\d+),(\\d+)$", Pattern.MULTILINE).matcher(raw);
    while (ack.find()) {
      acknowledgements.put(
          Long.parseLong(ack.group(1)),
          new long[] {
            Long.parseLong(ack.group(2)), Long.parseLong(ack.group(3)), Long.parseLong(ack.group(4))
          });
    }
    var starts = matches(raw, "(?m)^START,(\\d+)$");
    var flushes = matches(raw, "(?m)^FLUSHED,(\\d+)$");
    boolean acknowledged =
        producerStatus == 0
            && !flushes.isEmpty()
            && Pattern.compile("^ACK,", Pattern.MULTILINE).matcher(raw).results().count() == count
            && acknowledgements.size() == count;
    for (long sequence = 0; sequence < count; sequence++) {
      var receipt = acknowledgements.get(sequence);
      acknowledged &= receipt != null && receipt[2] == sequence;
    }
    var jitters =
        acknowledgements.values().stream()
            .map(receipt -> (double) Math.abs(receipt[1] - receipt[0]))
            .sorted()
            .toList();
    Double maxJitter = jitters.isEmpty() ? null : jitters.getLast();
    var result = new LinkedHashMap<String, Object>();
    result.put("status", "invalid");
    result.put("acknowledgements", acknowledgements.size());
    result.put("producer_complete", acknowledged);
    result.put("offer_max_jitter_ms", maxJitter);
    result.put("offer_p95_jitter_ms", percentile(jitters));
    if (starts.isEmpty()) {
      result.put("reason", "Missing producer start");
      return result;
    }
    double start = Long.parseLong(starts.getFirst()) / 1000.0;
    var readings =
        csv(trial.resolve("samples.csv")).stream()
            .filter(row -> timestamp(row.get("observed_at")) >= start)
            .toList();
    if (readings.isEmpty()) {
      result.put("reason", "No post-start observations");
      return result;
    }
    var writer = read(trial.resolve("writer-final.json"));
    double finish = start + number(profile, "offer_seconds");
    var completion =
        flushes.isEmpty()
            ? null
            : settledCompletion(
                readings, count, Math.max(finish, Long.parseLong(flushes.getFirst()) / 1000.0));
    Double drain = completion == null ? null : completion - finish;
    var last = readings.getLast();
    var log = Files.readString(trial.resolve("app.log"));
    var listener = listenerLifecycle(log);
    var commits = new HashMap<String, long[]>();
    var commit = Pattern.compile("LAB_COMMIT ([0-9a-f-]+) (\\d+) (\\d+)").matcher(log);
    while (commit.find()) {
      commits.put(
          commit.group(1),
          new long[] {Long.parseLong(commit.group(2)), Long.parseLong(commit.group(3))});
    }
    var latency = new ArrayList<Double>();
    var service = new ArrayList<Double>();
    for (var event : integrity.sequences().entrySet()) {
      var timing = commits.get(event.getKey());
      var receipt = acknowledgements.get(event.getValue());
      if (timing != null) {
        service.add(timing[1] / 1_000_000.0);
        if (receipt != null) {
          latency.add((double) (timing[0] - receipt[1]));
        }
      }
    }
    latency.sort(Comparator.naturalOrder());
    service.sort(Comparator.naturalOrder());
    var invalid = new ArrayList<String>();
    if (!acknowledged
        || maxJitter == null
        || maxJitter > number(profile, "max_offer_jitter_ms")
        || percentile(jitters) > number(profile, "max_p95_offer_jitter_ms")) {
      invalid.add("Producer acknowledgements or offer timing diverged from the profile");
    }
    if (!integrity.unexpected().isEmpty()
        || !integrity.payloadMismatches().isEmpty()
        || integrity.duplicateRows() != 0) {
      invalid.add("Stored identity or payload differs from the manifest");
    }
    if (!commits.keySet().containsAll(integrity.sequences().keySet())
        || !integrity.expectedIds().containsAll(commits.keySet())
        || latency.size() != integrity.sequences().size()
        || latency.stream().anyMatch(value -> value < 0)) {
      invalid.add("Commit timing does not cover the stored identities");
    }
    var resourceNames = new HashSet<String>();
    for (var line : Files.readAllLines(trial.resolve("resources.jsonl"))) {
      Object name = object(JSON.readValue(line, Map.class)).get("Name");
      if (name instanceof String serviceName && !serviceName.isBlank()) {
        resourceNames.add(serviceName);
      }
    }
    if (resourceNames.size() != 3) {
      invalid.add("Resource readings are missing for one or more services");
    }
    if (value(last, "end_offset") != count
        || readings.stream().anyMatch(row -> value(row, "start_offset") != 0)) {
      invalid.add("Observed topic extent differs from the manifest");
    }
    if (!list(listener.get("assignments")).equals(List.of("synthetic-settlement-events-0"))) {
      invalid.add("The listener did not retain a single assignment");
    }
    for (var container :
        list(
            JSON.readValue(Files.readString(trial.resolve("containers-final.json")), List.class))) {
      var state = object(container);
      if (number(state, "restart_count") != 0 || !Boolean.TRUE.equals(state.get("running"))) {
        invalid.add("A service restarted or exited during the trial");
        break;
      }
    }
    if ("bounded".equals(mode)
        && (Boolean.TRUE.equals(listener.get("stopped"))
            || !list(listener.get("revoked_or_lost")).isEmpty())) {
      invalid.add("The bounded listener stopped or lost its assignment");
    }
    long poolPeak = maximum(readings, "writer_active");
    long poolMax = ((Number) writer.get("pool_max")).longValue();
    if (poolMax != number(profile, "pool_limit") || poolPeak > poolMax) {
      invalid.add("Observed writer pool differs from the declared connection budget");
    }
    boolean complete =
        drain != null
            && drain <= number(profile, "recovery_deadline_seconds")
            && integrity.missing().isEmpty()
            && number(writer, "active") == 0
            && number(writer, "failures") == 0;
    var incomplete = new ArrayList<String>();
    if (drain == null || drain > number(profile, "recovery_deadline_seconds")) {
      incomplete.add("Did not reach settled completion by the recovery deadline");
    }
    if (!integrity.missing().isEmpty()) {
      incomplete.add(integrity.missing().size() + " expected IDs remained absent");
    }
    if (number(writer, "active") != 0 || number(writer, "failures") != 0) {
      incomplete.add("The writer still had active or failed tasks");
    }
    double elapsed = (complete ? completion : timestamp(last.get("observed_at"))) - start;
    result.put("status", invalid.isEmpty() ? complete ? "complete" : "incomplete" : "invalid");
    result.put("reasons", invalid.isEmpty() ? incomplete : invalid);
    result.put("sample_count", readings.size());
    result.put("peak_lag", maximum(readings, "lag"));
    result.put(
        "peak_durable_outstanding",
        readings.stream()
            .mapToLong(row -> value(row, "end_offset") - value(row, "durable_rows"))
            .max()
            .orElseThrow());
    result.put("committed_offset", value(last, "committed_offset"));
    result.put("drain_seconds", drain);
    result.put("sampled_durable_rows", value(last, "durable_rows"));
    result.put("exact_rows_at_export", integrity.durableRows());
    result.put(
        "durable_events_per_second", elapsed > 0 ? value(last, "durable_rows") / elapsed : null);
    result.put("listener", listener);
    result.put("remaining_rows", integrity.missing().size());
    result.put("configured_pool_max", poolMax);
    result.put("exact_pool_peak", poolPeak == poolMax ? poolMax : null);
    result.put("service_latency_samples", service.size());
    result.put("service_p50_ms", median(service));
    result.put("service_p95_ms", percentile(service));
    result.put("latency_samples", latency.size());
    result.put("p50_ms", median(latency));
    result.put("p95_ms", percentile(latency));
    result.put("writer_timeouts", value(last, "writer_timeouts"));
    result.put("active_tasks", writer.get("active"));
    result.put("peak_tasks", writer.get("peak"));
    result.put("failed_writes", writer.get("failures"));
    long acquisitions = value(last, "writer_acquisitions");
    result.put(
        "mean_acquire_ms",
        acquisitions > 0
            ? 1000 * Double.parseDouble(last.get("writer_acquisition_seconds")) / acquisitions
            : null);
    result.put("max_writer_pending", maximum(readings, "writer_pending"));
    result.put("max_writer_active", poolPeak);
    result.put("max_poll_sample", maximum(readings, "max_batch_size_window"));
    return result;
  }

  static int finish(Path profilePath, Path output, String mode, String revision)
      throws IOException {
    var profile = read(profilePath);
    if ("diagnostic".equals(mode)) {
      var trial = trialResult(output.resolve("diagnostic-bounded"), "bounded");
      write(output.resolve("decision.json"), Map.of("result", "diagnostic", "trial", trial));
      return supportsTrial(trial, profile) ? 0 : 1;
    }
    int pairCount = "calibration".equals(mode) ? 1 : 3;
    var results = new ArrayList<Map<String, Object>>();
    var contracts = new ArrayList<Map<String, Object>>();
    boolean accepted = true;
    for (int pair = 1; pair <= pairCount; pair++) {
      var modes = pair % 2 != 0 ? List.of("bounded", "unbounded") : List.of("unbounded", "bounded");
      for (var trialMode : modes) {
        var result = trialResult(output.resolve(pair + "-" + trialMode), trialMode);
        result.put("pair", pair);
        results.add(result);
        accepted &= supportsTrial(result, profile);
      }
      boolean resources = false;
      boolean settings = false;
      try {
        var bounded = output.resolve(pair + "-bounded");
        var unsafe = output.resolve(pair + "-unbounded");
        resources = resourceContract(bounded).equals(resourceContract(unsafe));
        settings =
            comparisonConfig(bounded, "bounded").equals(comparisonConfig(unsafe, "unbounded"));
      } catch (IOException | RuntimeException failure) {
        resources = false;
        settings = false;
      }
      contracts.add(
          Map.of(
              "pair",
              pair,
              "matched_images_and_budgets",
              resources,
              "matched_settings_except_admission",
              settings));
      accepted &= resources && settings;
    }
    var verdict =
        accepted ? "calibration".equals(mode) ? "calibration" : "supported" : "inconclusive";
    write(
        output.resolve("decision.json"),
        Map.of("result", verdict, "trials", results, "pairs", contracts, "limits", LIMITS));
    report(output, profile, revision, verdict, results);
    return accepted ? 0 : 1;
  }

  private static Map<String, Object> trialResult(Path directory, String mode) {
    try {
      var row = read(directory.resolve("result.json"));
      row.put("mode", mode);
      return row;
    } catch (IOException | RuntimeException failure) {
      var row = new LinkedHashMap<String, Object>();
      row.put("mode", mode);
      row.put("status", "invalid");
      row.put("reason", failure.toString());
      return row;
    }
  }

  private static List<String> resourceContract(Path directory) throws IOException {
    var result = new ArrayList<String>();
    for (var container :
        list(JSON.readValue(Files.readString(directory.resolve("containers.json")), List.class))) {
      var row = object(container);
      result.add(
          JSON.writeValueAsString(
              List.of(
                  row.get("image"),
                  row.get("image_id"),
                  row.get("nano_cpus"),
                  row.get("memory_bytes"))));
    }
    result.sort(Comparator.naturalOrder());
    return result;
  }

  private static Map<String, Object> comparisonConfig(Path directory, String mode)
      throws IOException {
    var config = read(directory.resolve("compose.json"));
    var project = String.valueOf(config.remove("name"));
    var app = object(object(config.get("services")).get("app"));
    var unsafe = object(app.get("environment")).remove("SETTLEMENT_INGESTION_UNSAFE");
    if (!Boolean.toString("unbounded".equals(mode)).equalsIgnoreCase(String.valueOf(unsafe))) {
      throw new IllegalArgumentException(
          "Resolved Compose configuration selected the wrong ingestion mode");
    }
    for (var section : List.of("networks", "volumes")) {
      for (var entry : object(config.get(section)).values()) {
        var resource = object(entry);
        if (resource.get("name") instanceof String name && name.startsWith(project + "_")) {
          resource.put("name", name.substring(project.length() + 1));
        }
      }
    }
    return config;
  }

  private static void report(
      Path output,
      Map<String, Object> profile,
      String revision,
      String verdict,
      List<Map<String, Object>> results)
      throws IOException {
    var report = new StringBuilder("# Settlement Load Lab comparison\n\n");
    report
        .append("Result **")
        .append(verdict)
        .append("** at revision \u0060")
        .append(revision)
        .append("\u0060.\n\n");
    report
        .append("Each trial offered ")
        .append(profile.get("count"))
        .append(" synthetic events using the \u0060")
        .append(profile.get("phases"))
        .append("\u0060 schedule and a ")
        .append(profile.get("hold"))
        .append(" PostgreSQL hold.\n")
        .append("The schedule lists each phase as seconds and events per second.\n\n")
        .append(
            "| Pair | Mode | Status | Peak Kafka lag | Durable rows | Committed offset | Pool timeouts | Drain seconds |\n")
        .append("| --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for (var row : results) {
      var columns = new ArrayList<String>();
      for (var key :
          List.of(
              "pair",
              "mode",
              "status",
              "peak_lag",
              "exact_rows_at_export",
              "committed_offset",
              "writer_timeouts")) {
        columns.add(String.valueOf(row.getOrDefault(key, "n/a")));
      }
      columns.add(
          row.get("drain_seconds") instanceof Number drain
              ? String.format(Locale.ROOT, "%.1f", drain.doubleValue())
              : "n/a");
      report.append("| ").append(String.join(" | ", columns)).append(" |\n");
    }
    report
        .append("\n")
        .append(LIMITS)
        .append(
            "\n\nSee \u0060decision.json\u0060 for the trial checks and each trial directory for raw evidence.\n");
    Files.writeString(output.resolve("RESULT.md"), report);
  }

  private static List<Map<String, String>> csv(Path path) throws IOException {
    var lines = Files.readAllLines(path);
    if (lines.isEmpty()) {
      throw new IllegalArgumentException("Missing CSV header");
    }
    var keys = lines.getFirst().split(",", -1);
    var rows = new ArrayList<Map<String, String>>();
    for (var line : lines.subList(1, lines.size())) {
      var fields = line.split(",", -1);
      if (fields.length != keys.length) {
        throw new IllegalArgumentException("CSV row differs from its header");
      }
      var row = new HashMap<String, String>();
      for (int field = 0; field < keys.length; field++) {
        row.put(keys[field], fields[field]);
      }
      rows.add(row);
    }
    return rows;
  }

  private static double timestamp(String value) {
    var instant = Instant.parse(value).truncatedTo(ChronoUnit.MICROS);
    return instant.getEpochSecond() + instant.getNano() / 1_000_000_000.0;
  }

  private static List<String> matches(String text, String expression) {
    return Pattern.compile(expression)
        .matcher(text)
        .results()
        .map(match -> match.group(1))
        .toList();
  }

  private static long maximum(List<Map<String, String>> readings, String key) {
    return readings.stream().mapToLong(row -> value(row, key)).max().orElseThrow();
  }

  private static long value(Map<String, String> row, String key) {
    var value = row.get(key);
    if ("committed_offset".equals(key) && "".equals(value)) {
      return 0;
    }
    if (value == null) {
      throw new IllegalArgumentException("Missing CSV field " + key);
    }
    return Long.parseLong(value);
  }

  private static double number(Map<String, Object> row, String key) {
    var value = row.get(key);
    return value instanceof Number number ? number.doubleValue() : Double.NaN;
  }

  private static Double median(List<Double> values) {
    if (values.isEmpty()) {
      return null;
    }
    int middle = values.size() / 2;
    return values.size() % 2 == 1
        ? values.get(middle)
        : (values.get(middle - 1) + values.get(middle)) / 2;
  }

  private static Double percentile(List<Double> values) {
    return values.isEmpty() ? null : values.get((int) Math.ceil(values.size() * 0.95) - 1);
  }

  private static Map<String, Object> read(Path path) throws IOException {
    return object(JSON.readValue(Files.readString(path), Map.class));
  }

  private static void write(Path path, Object value) throws IOException {
    Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> object(Object value) {
    return value instanceof Map<?, ?> ? (Map<String, Object>) value : new LinkedHashMap<>();
  }

  private static List<?> list(Object value) {
    return value instanceof List<?> values ? values : List.of();
  }
}
