package dev.joaocorsi.settlementlab.adapter.in.kafka;

import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.application.IngestSettlementBatch;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.util.Iterator;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

public final class SettlementBatchListener {
  private final IngestSettlementBatch ingestion;
  private final SettlementEventJson json;

  public SettlementBatchListener(IngestSettlementBatch ingestion, SettlementEventJson json) {
    this.ingestion = ingestion;
    this.json = json;
  }

  @KafkaListener(id = "settlement-ingestion", idIsGroup = false, topics = "${settlement.topic}")
  public void ingest(List<ConsumerRecord<String, String>> batch) {
    // Defer each decode until its turn so a later bad payload preserves any committed prefix.
    ingestion.ingest(
        batch.size(),
        () ->
            new Iterator<SettlementEvent>() {
              private final Iterator<ConsumerRecord<String, String>> records = batch.iterator();

              @Override
              public boolean hasNext() {
                return records.hasNext();
              }

              @Override
              public SettlementEvent next() {
                return json.decode(records.next().value());
              }
            });
  }
}
