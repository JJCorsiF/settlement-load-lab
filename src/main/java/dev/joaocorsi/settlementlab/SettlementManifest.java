package dev.joaocorsi.settlementlab;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;

final class SettlementManifest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    private SettlementManifest() {
    }

    static List<SettlementEvent> generate(UUID runId, long seed, int count) {
        if (count < 1) {
            throw new IllegalArgumentException("Event count must be positive");
        }

        var random = new SplittableRandom(seed);
        var events = new ArrayList<SettlementEvent>(count);
        for (int sequence = 0; sequence < count; sequence++) {
            var eventId = UUID.nameUUIDFromBytes((runId + ":" + seed + ":" + sequence)
                    .getBytes(StandardCharsets.UTF_8));
            var occurredAt = START.plusSeconds(sequence);
            events.add(new SettlementEvent(runId, eventId, "synthetic-merchant-" + random.nextInt(1, 17),
                    occurredAt.atOffset(ZoneOffset.UTC).toLocalDate().toString(), sequence,
                    occurredAt, occurredAt.plusSeconds(1)));
        }
        return List.copyOf(events);
    }
}
