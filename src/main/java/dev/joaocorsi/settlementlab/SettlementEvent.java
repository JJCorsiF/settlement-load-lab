package dev.joaocorsi.settlementlab;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import tools.jackson.databind.json.JsonMapper;

record SettlementEvent(UUID runId, UUID eventId, String merchantId, String settlementWindow,
        long sequenceNumber, Instant occurredAt, Instant producedAt) {

    static final JsonMapper JSON = JsonMapper.builder().build();

    SettlementEvent {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(merchantId, "merchantId");
        Objects.requireNonNull(settlementWindow, "settlementWindow");
        Objects.requireNonNull(occurredAt, "occurredAt");
        Objects.requireNonNull(producedAt, "producedAt");
    }
}
