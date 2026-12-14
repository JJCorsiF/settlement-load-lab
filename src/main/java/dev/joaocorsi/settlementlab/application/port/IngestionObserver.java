package dev.joaocorsi.settlementlab.application.port;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;

public interface IngestionObserver {
  void batchStarted(int size);

  void deliveryAttempted();

  void duplicateAccepted();

  void writeStarted();

  void writeFinished();

  default void eventStored(SettlementEvent event, long serviceNanos) {}

  default void writeFailed() {}
}
