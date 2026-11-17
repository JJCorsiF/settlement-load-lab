package dev.joaocorsi.settlementlab.adapter.json;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;

public final class SettlementEventJson {
  private final JsonMapper mapper = JsonMapper.builder().build();

  public String encode(SettlementEvent event) {
    return mapper.writeValueAsString(
        new WireEvent(
            event.runId(),
            event.eventId(),
            event.merchantId(),
            event.settlementWindow(),
            event.sequenceNumber(),
            event.occurredAt(),
            event.producedAt()));
  }

  public SettlementEvent decode(String payload) {
    var wire = Objects.requireNonNull(mapper.readValue(payload, WireEvent.class), "event payload");
    return new SettlementEvent(
        wire.runId(),
        wire.eventId(),
        wire.merchantId(),
        wire.settlementWindow(),
        Objects.requireNonNull(wire.sequenceNumber(), "sequenceNumber"),
        wire.occurredAt(),
        wire.producedAt());
  }

  private record WireEvent(
      UUID runId,
      UUID eventId,
      String merchantId,
      String settlementWindow,
      Long sequenceNumber,
      Instant occurredAt,
      Instant producedAt) {}
}
