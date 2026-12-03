package dev.joaocorsi.settlementlab.adapter.out.jdbc;

import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.Duration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

public final class SlowSettlementEventStore implements SettlementEventStore {
  private final SettlementEventStore store;
  private final JdbcTemplate jdbc;
  private final TransactionTemplate transaction;
  private final double holdSeconds;

  public SlowSettlementEventStore(
      SettlementEventStore store,
      JdbcTemplate jdbc,
      TransactionTemplate transaction,
      Duration hold) {
    if (hold.isNegative() || hold.isZero()) {
      throw new IllegalArgumentException("Transaction hold must be positive when enabled");
    }
    this.store = store;
    this.jdbc = jdbc;
    this.transaction = transaction;
    this.holdSeconds = hold.toSeconds() + hold.getNano() / 1_000_000_000.0;
  }

  @Override
  public boolean insert(SettlementEvent event) {
    return Boolean.TRUE.equals(
        transaction.execute(
            status -> {
              boolean inserted = store.insert(event);
              jdbc.queryForList("SELECT pg_sleep(?)", holdSeconds);
              return inserted;
            }));
  }
}
