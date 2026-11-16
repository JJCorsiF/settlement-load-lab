package dev.joaocorsi.settlementlab;

import java.util.List;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class SettlementBatchListener {
    static final String ID = "settlement-ingestion";

    private final SettlementEventWriter writer;
    private final Counter attempts;
    private final Counter duplicates;
    private final DistributionSummary batchSize;

    SettlementBatchListener(SettlementEventWriter writer, MeterRegistry metrics) {
        this.writer = writer;
        this.attempts = metrics.counter("settlement.ingestion.delivery.attempts");
        this.duplicates = metrics.counter("settlement.ingestion.duplicates");
        this.batchSize = metrics.summary("settlement.ingestion.batch.size");
    }

    @KafkaListener(id = ID, idIsGroup = false, topics = "${settlement.topic}")
    void ingest(List<ConsumerRecord<String, String>> batch) {
        batchSize.record(batch.size());
        // The first slice writes synchronously. Each statement commits before the next one starts.
        // Throwing keeps the entire batch uncommitted, including rows already in PostgreSQL.
        for (var record : batch) {
            attempts.increment();
            var event = SettlementEvent.JSON.readValue(record.value(), SettlementEvent.class);
            if (!writer.insert(event)) {
                duplicates.increment();
            }
        }
    }
}
