package dev.joaocorsi.settlementlab.application.port;

import dev.joaocorsi.settlementlab.domain.SettlementEvent;

public interface SettlementEventStore {
    /**
     * Returns true after inserting the event durably. A duplicate (run ID, event ID)
     * returns false and preserves the original row. Any other failure propagates.
     */
    boolean insert(SettlementEvent event);
}
