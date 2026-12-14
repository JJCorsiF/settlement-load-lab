package dev.joaocorsi.settlementlab.adapter.in.cli;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class ManifestVerification {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  private ManifestVerification() {}

  static Integrity compare(Path manifest, Path durable) throws IOException {
    var expected = read(manifest);
    if (expected.events().isEmpty() || expected.duplicates() > 0) {
      throw new IllegalArgumentException(
          "The expected manifest must contain unique events and cannot be empty");
    }
    var actual = read(durable);
    var missing = new ArrayList<String>();
    var unexpected = new ArrayList<String>();
    var mismatches = new ArrayList<String>();
    var sequences = new LinkedHashMap<String, Long>();
    for (var id : expected.events().keySet()) {
      if (!actual.events().containsKey(id)) {
        missing.add(id);
      }
    }
    for (var entry : actual.events().entrySet()) {
      var id = entry.getKey();
      var event = entry.getValue();
      sequences.put(id, event.sequence());
      if (!expected.events().containsKey(id)) {
        unexpected.add(id);
      } else if (!event.equals(expected.events().get(id))) {
        mismatches.add(id);
      }
    }
    return new Integrity(
        List.copyOf(missing),
        List.copyOf(unexpected),
        List.copyOf(mismatches),
        actual.duplicates(),
        actual.events().size() + actual.duplicates(),
        Map.copyOf(sequences),
        Set.copyOf(expected.events().keySet()));
  }

  private static Dataset read(Path path) throws IOException {
    var events = new TreeMap<String, Event>();
    int duplicates = 0;
    int lineNumber = 0;
    try (var source = Files.newBufferedReader(path)) {
      for (String line; (line = source.readLine()) != null; ) {
        lineNumber++;
        try {
          var node = JSON.readTree(line);
          if (node == null
              || !node.isObject()
              || node.size() != 7
              || !node.path("sequenceNumber").isIntegralNumber()
              || !node.path("sequenceNumber").canConvertToLong()) {
            throw new IllegalArgumentException("Invalid settlement event shape");
          }
          var id = text(node, "eventId");
          var event =
              new Event(
                  text(node, "runId"),
                  text(node, "merchantId"),
                  text(node, "settlementWindow"),
                  node.path("sequenceNumber").asLong(),
                  instant(node, "occurredAt"),
                  instant(node, "producedAt"));
          if (events.put(id, event) != null) {
            duplicates++;
          }
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException failure) {
          throw new IllegalArgumentException(
              path + ":" + lineNumber + ": " + failure.getMessage(), failure);
        }
      }
    }
    return new Dataset(events, duplicates);
  }

  private static String text(JsonNode node, String field) {
    var value = node.path(field);
    if (!value.isString() || value.asString().isEmpty()) {
      throw new IllegalArgumentException("Invalid settlement event field " + field);
    }
    return value.asString();
  }

  private static Instant instant(JsonNode node, String field) {
    try {
      return OffsetDateTime.parse(text(node, field)).toInstant();
    } catch (DateTimeParseException failure) {
      throw new IllegalArgumentException("Invalid offset timestamp in " + field, failure);
    }
  }

  record Integrity(
      List<String> missing,
      List<String> unexpected,
      List<String> payloadMismatches,
      int duplicateRows,
      int durableRows,
      Map<String, Long> sequences,
      Set<String> expectedIds) {
    Map<String, Object> report() {
      var values = new LinkedHashMap<String, Object>();
      values.put("missing", missing);
      values.put("unexpected", unexpected);
      values.put("payload_mismatches", payloadMismatches);
      values.put("duplicate_rows", duplicateRows);
      values.put("durable_rows", durableRows);
      return values;
    }

    boolean exact() {
      return missing.isEmpty()
          && unexpected.isEmpty()
          && payloadMismatches.isEmpty()
          && duplicateRows == 0;
    }
  }

  private record Dataset(Map<String, Event> events, int duplicates) {}

  private record Event(
      String runId,
      String merchantId,
      String settlementWindow,
      long sequence,
      Instant occurredAt,
      Instant producedAt) {}
}
