package dev.joaocorsi.settlementlab.application.port;

import java.util.List;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;

public interface SettlementEventPublisher {
    /** Returns after every event has been acknowledged, or throws if publication did not complete. */
    void publish(List<SettlementEvent> manifest) throws InterruptedException;
}
