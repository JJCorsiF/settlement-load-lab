package dev.joaocorsi.settlementlab.application.port;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.util.List;

public interface SettlementEventPublisher {
  /** Returns after every event has been acknowledged, or throws if publication did not complete. */
  void publish(List<SettlementEvent> manifest) throws InterruptedException;
}
