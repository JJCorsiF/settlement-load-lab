package dev.joaocorsi.settlementlab.adapter.out.metrics;

import dev.joaocorsi.settlementlab.application.port.IngestionObserver;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class MicrometerIngestionObserver implements IngestionObserver {
  private static final Logger LOG = LoggerFactory.getLogger(MicrometerIngestionObserver.class);
  private final Counter attempts;
  private final Counter failures;
  private final Counter duplicates;
  private final DistributionSummary batchSize;
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicInteger peak = new AtomicInteger();

  public MicrometerIngestionObserver(MeterRegistry metrics) {
    this.failures = metrics.counter("settlement.ingestion.writer.failures");
    this.attempts = metrics.counter("settlement.ingestion.delivery.attempts");
    this.duplicates = metrics.counter("settlement.ingestion.duplicates");
    this.batchSize = metrics.summary("settlement.ingestion.batch.size");
    metrics.gauge("settlement.ingestion.writes.active", active);
    metrics.gauge("settlement.ingestion.writes.peak", peak);
  }

  @Override
  public void batchStarted(int size) {
    batchSize.record(size);
  }

  @Override
  public void deliveryAttempted() {
    attempts.increment();
  }

  @Override
  public void duplicateAccepted() {
    duplicates.increment();
  }

  @Override
  public void writeStarted() {
    peak.accumulateAndGet(active.incrementAndGet(), Math::max);
  }

  @Override
  public void eventStored(SettlementEvent event, long serviceNanos) {
    if (LOG.isDebugEnabled()) {
      LOG.debug("LAB_COMMIT {} {} {}", event.eventId(), System.currentTimeMillis(), serviceNanos);
    }
  }

  @Override
  public void writeFailed() {
    failures.increment();
  }

  @Override
  public void writeFinished() {
    active.decrementAndGet();
  }
}
