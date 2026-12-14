package dev.joaocorsi.settlementlab.adapter.out.kafka;

import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.application.port.SettlementEventPublisher;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaSettlementEventPublisher
    implements SettlementEventPublisher, AutoCloseable {
  private final KafkaProducer<String, String> producer;
  private final String topic;
  private final SettlementEventJson json;

  public KafkaSettlementEventPublisher(String brokers, String topic, SettlementEventJson json) {
    this.topic = topic;
    this.json = json;
    this.producer =
        new KafkaProducer<>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                brokers,
                ProducerConfig.ACKS_CONFIG,
                "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                true,
                ProducerConfig.MAX_BLOCK_MS_CONFIG,
                10_000),
            new StringSerializer(),
            new StringSerializer());
  }

  @Override
  public void publish(List<SettlementEvent> manifest) throws InterruptedException {
    for (var event : manifest) {
      try {
        send(event, null).get(10, TimeUnit.SECONDS);
      } catch (ExecutionException | TimeoutException failure) {
        throw new IllegalStateException(
            "Kafka did not acknowledge event " + event.eventId(), failure);
      }
    }
  }

  void prepare() {
    producer.partitionsFor(topic);
  }

  Future<RecordMetadata> send(SettlementEvent event, Callback callback) {
    return producer.send(
        new ProducerRecord<>(topic, event.eventId().toString(), json.encode(event)), callback);
  }

  void flush() {
    producer.flush();
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(5));
  }
}
