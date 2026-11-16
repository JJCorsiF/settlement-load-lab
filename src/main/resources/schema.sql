-- Synthetic reporting only. No monetary calculations or real customer data.
CREATE TABLE IF NOT EXISTS received_event (
    run_id UUID NOT NULL,
    event_id UUID NOT NULL,
    merchant_id VARCHAR(100) NOT NULL,
    settlement_window VARCHAR(100) NOT NULL,
    sequence_number BIGINT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    produced_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, event_id)
);
