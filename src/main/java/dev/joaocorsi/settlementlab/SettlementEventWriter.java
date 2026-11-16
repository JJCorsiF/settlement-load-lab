package dev.joaocorsi.settlementlab;

import java.time.ZoneOffset;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
class SettlementEventWriter {
    private final JdbcTemplate jdbc;

    SettlementEventWriter(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    boolean insert(SettlementEvent event) {
        return jdbc.update("""
                INSERT INTO received_event (
                    run_id, event_id, merchant_id, settlement_window,
                    sequence_number, occurred_at, produced_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (run_id, event_id) DO NOTHING
                """, event.runId(), event.eventId(), event.merchantId(), event.settlementWindow(),
                event.sequenceNumber(), event.occurredAt().atOffset(ZoneOffset.UTC),
                event.producedAt().atOffset(ZoneOffset.UTC)) == 1;
    }
}
