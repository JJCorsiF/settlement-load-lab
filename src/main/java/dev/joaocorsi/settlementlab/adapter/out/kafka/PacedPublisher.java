package dev.joaocorsi.settlementlab.adapter.out.kafka;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.io.PrintStream;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class PacedPublisher {
  public void publish(
      KafkaSettlementEventPublisher publisher,
      List<SettlementEvent> events,
      List<Long> offsets,
      PrintStream output)
      throws InterruptedException {
    if (events.size() != offsets.size()) {
      throw new IllegalArgumentException("Every event requires a scheduled offer");
    }
    publisher.prepare();
    long clockStart = System.nanoTime();
    long epochStart = System.currentTimeMillis();
    output.printf("START,%d%n", epochStart);
    var failure = new AtomicReference<Exception>();
    for (int index = 0; index < events.size(); index++) {
      long offset = offsets.get(index);
      TimeUnit.NANOSECONDS.sleep(clockStart + offset - System.nanoTime());
      var event = events.get(index);
      long offered = System.currentTimeMillis();
      long planned = epochStart + TimeUnit.NANOSECONDS.toMillis(offset);
      publisher.send(
          event,
          (metadata, error) -> {
            if (error == null) {
              output.printf(
                  "ACK,%d,%d,%d,%d%n", event.sequenceNumber(), planned, offered, metadata.offset());
            } else {
              failure.compareAndSet(null, error);
              output.printf("ERROR,%d,%s%n", event.sequenceNumber(), error);
            }
          });
    }
    publisher.flush();
    output.printf("FLUSHED,%d%n", System.currentTimeMillis());
    if (failure.get() != null || output.checkError()) {
      throw new IllegalStateException(
          "Could not acknowledge and record every offer", failure.get());
    }
  }
}
