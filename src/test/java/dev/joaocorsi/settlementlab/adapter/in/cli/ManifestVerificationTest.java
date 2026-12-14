package dev.joaocorsi.settlementlab.adapter.in.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ManifestVerificationTest {
  private static final String EVENT =
      """
      {"runId":"run-1","eventId":"event-1","merchantId":"merchant-1","settlementWindow":"2026-01-01","sequenceNumber":0,"occurredAt":"2026-01-01T00:00:00Z","producedAt":"2026-01-01T00:00:00Z"}
      """;

  @TempDir Path output;

  @Test
  void acceptsTheSamePayloadWithEquivalentTimestampFormatting() throws IOException {
    var formatted = EVENT.replaceFirst("2026-01-01T00:00:00Z", "2025-12-31T21:00:00.000000-03:00");

    var result = compare(EVENT, formatted);

    assertTrue(result.exact());
    assertEquals(1, result.durableRows());
  }

  @Test
  void rejectsEachContentDifference() throws IOException {
    var missing = compare(EVENT, "");
    var unexpected = compare(EVENT, EVENT + EVENT.replace("event-1", "event-2"));
    var altered = compare(EVENT, EVENT.replace("merchant-1", "merchant-2"));
    var nanosecond = compare(EVENT, EVENT.replaceFirst("00:00:00Z", "00:00:00.000000001Z"));
    var duplicate = compare(EVENT, EVENT + EVENT);

    assertEquals(List.of("event-1"), missing.missing());
    assertEquals(List.of("event-2"), unexpected.unexpected());
    assertEquals(List.of("event-1"), altered.payloadMismatches());
    assertEquals(List.of("event-1"), nanosecond.payloadMismatches());
    assertEquals(1, duplicate.duplicateRows());
    for (var result : List.of(missing, unexpected, altered, nanosecond, duplicate)) {
      assertFalse(result.exact());
    }
  }

  @Test
  void rejectsAnEmptyExpectedManifest() {
    var failure = assertThrows(IllegalArgumentException.class, () -> compare("", ""));
    assertTrue(failure.getMessage().contains("cannot be empty"));
  }

  private ManifestVerification.Integrity compare(String expected, String durable)
      throws IOException {
    var manifestFile = Files.writeString(output.resolve("manifest.jsonl"), expected);
    var durableFile = Files.writeString(output.resolve("durable.jsonl"), durable);
    return ManifestVerification.compare(manifestFile, durableFile);
  }
}
