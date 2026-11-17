package dev.joaocorsi.settlementlab.application;

import java.time.Instant;
import java.util.UUID;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class SettlementManifestTest {
    private final UUID run = UUID.fromString("ead34c71-88c3-4419-a281-6e4b38c8ed86");
    private final GenerateSettlementManifest generator = new GenerateSettlementManifest();

    @Test
    void generatesOneCanonicalEventAtSequenceZero() {
        // Given a fixed run and seed
        var expected = new SettlementEvent(run, UUID.fromString("59af3eef-e665-3ee1-a651-27cb1750ec57"),
                "synthetic-merchant-15", "2026-01-01", 0,
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T00:00:01Z"));

        // When generating one event
        var manifest = generator.generate(run, 42, 1);

        // Then every canonical field matches
        assertThat(manifest).containsExactly(expected);
    }

    @Test
    void regeneratesStableEventsAndCanExtendAManifestWithoutChangingItsPrefix() {
        // Given a three-event manifest
        var first = generator.generate(run, 42, 3);

        // When regenerating it or extending it with the same inputs
        var repeated = generator.generate(run, 42, 3);
        var extended = generator.generate(run, 42, 5);

        // Then the same identities and payloads occupy the same sequence positions
        assertThat(repeated).isEqualTo(first);
        assertThat(extended).startsWith(first.toArray(SettlementEvent[]::new));
        assertThat(extended).extracting(SettlementEvent::eventId).doesNotHaveDuplicates();
        assertThat(extended).extracting(SettlementEvent::sequenceNumber).containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(extended).extracting(SettlementEvent::runId).containsOnly(run);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    void rejectsZeroAndNegativeManifestSizes(int size) {
        // Given a nonpositive event count
        // When generating the manifest
        var failure = catchThrowable(() -> generator.generate(run, 42, size));

        // Then no manifest is issued
        assertThat(failure).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("positive");
    }
}
