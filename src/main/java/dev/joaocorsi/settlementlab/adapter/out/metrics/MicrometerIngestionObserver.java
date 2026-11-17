package dev.joaocorsi.settlementlab.adapter.out.metrics;

import dev.joaocorsi.settlementlab.application.port.IngestionObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;

public final class MicrometerIngestionObserver implements IngestionObserver {
    private final Counter attempts;
    private final Counter duplicates;
    private final DistributionSummary batchSize;

    public MicrometerIngestionObserver(MeterRegistry metrics) {
        this.attempts = metrics.counter("settlement.ingestion.delivery.attempts");
        this.duplicates = metrics.counter("settlement.ingestion.duplicates");
        this.batchSize = metrics.summary("settlement.ingestion.batch.size");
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
}
