package dev.joaocorsi.settlementlab.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record SettlementEvent(UUID runId, UUID eventId, String merchantId, String settlementWindow,
        long sequenceNumber, Instant occurredAt, Instant producedAt) {

    public SettlementEvent {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(merchantId, "merchantId");
        Objects.requireNonNull(settlementWindow, "settlementWindow");
        Objects.requireNonNull(occurredAt, "occurredAt");
        Objects.requireNonNull(producedAt, "producedAt");
    }
}
