package dev.joaocorsi.settlementlab.bootstrap;

import dev.joaocorsi.settlementlab.adapter.in.kafka.SettlementBatchListener;
import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.adapter.out.jdbc.JdbcSettlementEventStore;
import dev.joaocorsi.settlementlab.adapter.out.metrics.MicrometerIngestionObserver;
import dev.joaocorsi.settlementlab.application.IngestSettlementBatch;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;

@Configuration(proxyBeanMethods = false)
class IngestionConfiguration {
    @Bean
    SettlementBatchListener settlementBatchListener(JdbcTemplate jdbc, MeterRegistry metrics) {
        var ingestion = new IngestSettlementBatch(new JdbcSettlementEventStore(jdbc),
                new MicrometerIngestionObserver(metrics));
        return new SettlementBatchListener(ingestion, new SettlementEventJson());
    }

    @Bean
    NewTopic settlementEvents(@Value("${settlement.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).build();
    }

    @Bean
    CommonContainerStoppingErrorHandler stopOnBatchFailure() {
        return new CommonContainerStoppingErrorHandler();
    }
}
