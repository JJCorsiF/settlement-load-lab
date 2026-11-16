package dev.joaocorsi.settlementlab;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

final class SettlementProducer implements AutoCloseable {
    private final KafkaProducer<String, String> producer;
    private final String topic;

    SettlementProducer(String brokers, String topic) {
        this.topic = topic;
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000), new StringSerializer(), new StringSerializer());
    }

    void publish(List<SettlementEvent> manifest) throws InterruptedException, ExecutionException, TimeoutException {
        for (var event : manifest) {
            var record = new ProducerRecord<>(topic, event.eventId().toString(),
                    SettlementEvent.JSON.writeValueAsString(event));
            producer.send(record).get(10, TimeUnit.SECONDS);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
