package dev.joaocorsi.settlementlab.application.port;

public interface IngestionObserver {
  void batchStarted(int size);

  void deliveryAttempted();

  void duplicateAccepted();

  void writeStarted();

  void writeFinished();
}
