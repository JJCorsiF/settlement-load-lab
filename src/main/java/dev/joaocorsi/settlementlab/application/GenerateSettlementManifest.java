package dev.joaocorsi.settlementlab.application;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.UUID;

public final class GenerateSettlementManifest {
  private final Instant start = Instant.parse("2026-01-01T00:00:00Z");

  public List<SettlementEvent> generate(UUID runId, long seed, int numberOfEvents) {
    Objects.requireNonNull(runId, "runId");
    if (numberOfEvents < 1) {
      throw new IllegalArgumentException("Event count must be positive");
    }

    var random = new SplittableRandom(seed);
    var events = new ArrayList<SettlementEvent>(numberOfEvents);
    for (int sequence = 0; sequence < numberOfEvents; sequence++) {
      var eventId =
          UUID.nameUUIDFromBytes(
              (runId + ":" + seed + ":" + sequence).getBytes(StandardCharsets.UTF_8));
      var occurredAt = start.plusSeconds(sequence);
      events.add(
          new SettlementEvent(
              runId,
              eventId,
              "synthetic-merchant-" + random.nextInt(1, 17),
              occurredAt.atOffset(ZoneOffset.UTC).toLocalDate().toString(),
              sequence,
              occurredAt,
              occurredAt.plusSeconds(1)));
    }
    return List.copyOf(events);
  }
}
