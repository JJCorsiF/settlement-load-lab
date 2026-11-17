package dev.joaocorsi.settlementlab.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SettlementEventTest {
  @ParameterizedTest
  @ValueSource(
      strings = {"runId", "eventId", "merchantId", "settlementWindow", "occurredAt", "producedAt"})
  void rejectsMissingRequiredFields(String missing) {
    // Given a report with one required field absent
    var run = UUID.fromString("ead34c71-88c3-4419-a281-6e4b38c8ed86");
    var event = UUID.fromString("59af3eef-e665-3ee1-a651-27cb1750ec57");
    var time = Instant.parse("2026-01-01T00:00:00Z");

    // When constructing the event
    var failure =
        catchThrowable(
            () ->
                new SettlementEvent(
                    missing.equals("runId") ? null : run,
                    missing.equals("eventId") ? null : event,
                    missing.equals("merchantId") ? null : "merchant",
                    missing.equals("settlementWindow") ? null : "2026-01-01",
                    0,
                    missing.equals("occurredAt") ? null : time,
                    missing.equals("producedAt") ? null : time));

    // Then the incomplete report is rejected and the missing field identified
    assertThat(failure).isInstanceOf(NullPointerException.class).hasMessage(missing);
  }
}
