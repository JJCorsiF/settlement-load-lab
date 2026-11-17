package dev.joaocorsi.settlementlab.adapter.out.jdbc;

import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.JdbcTemplate;

public final class JdbcSettlementEventStore implements SettlementEventStore {
  private final JdbcTemplate jdbc;

  public JdbcSettlementEventStore(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @Override
  public boolean insert(SettlementEvent event) {
    return jdbc.update(
            """
                INSERT INTO received_event (
                    run_id, event_id, merchant_id, settlement_window,
                    sequence_number, occurred_at, produced_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (run_id, event_id) DO NOTHING
                """,
            event.runId(),
            event.eventId(),
            event.merchantId(),
            event.settlementWindow(),
            event.sequenceNumber(),
            event.occurredAt().atOffset(ZoneOffset.UTC),
            event.producedAt().atOffset(ZoneOffset.UTC))
        == 1;
  }
}
