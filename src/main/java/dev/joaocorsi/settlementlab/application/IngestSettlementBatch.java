package dev.joaocorsi.settlementlab.application;

import dev.joaocorsi.settlementlab.application.port.IngestionObserver;
import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;

public final class IngestSettlementBatch {
    private final SettlementEventStore store;
    private final IngestionObserver observer;

    public IngestSettlementBatch(SettlementEventStore store, IngestionObserver observer) {
        this.store = store;
        this.observer = observer;
    }

    public void ingest(int size, Iterable<SettlementEvent> batch) {
        observer.batchStarted(size);
        var records = batch.iterator();
        while (records.hasNext()) {
            // The adapter can decode lazily. Count the attempt before decoding.
            observer.deliveryAttempted();
            if (!store.insert(records.next())) {
                observer.duplicateAccepted();
            }
        }
    }
}
