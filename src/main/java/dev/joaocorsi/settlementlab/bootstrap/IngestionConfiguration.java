package dev.joaocorsi.settlementlab.bootstrap;

import dev.joaocorsi.settlementlab.adapter.in.kafka.SettlementBatchListener;
import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.adapter.out.jdbc.JdbcSettlementEventStore;
import dev.joaocorsi.settlementlab.adapter.out.jdbc.SlowSettlementEventStore;
import dev.joaocorsi.settlementlab.adapter.out.metrics.MicrometerIngestionObserver;
import dev.joaocorsi.settlementlab.application.IngestSettlementBatch;
import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration(proxyBeanMethods = false)
class IngestionConfiguration {
  @Bean
  SettlementEventStore settlementEventStore(
      JdbcTemplate jdbc,
      PlatformTransactionManager transactions,
      @Value("${settlement.writer.transaction-hold:0ms}") Duration hold) {
    var writer = new JdbcSettlementEventStore(jdbc);
    return hold.isZero()
        ? writer
        : new SlowSettlementEventStore(writer, jdbc, new TransactionTemplate(transactions), hold);
  }

  @Bean
  SettlementBatchListener settlementBatchListener(
      SettlementEventStore store,
      MeterRegistry metrics,
      @Value("${settlement.ingestion.admission-limit}") int limit,
      @Value("${settlement.ingestion.unsafe}") boolean unsafe,
      @Value("${settlement.ingestion.batch-deadline}") Duration deadline) {
    var ingestion =
        new IngestSettlementBatch(
            store,
            new MicrometerIngestionObserver(metrics),
            Thread::startVirtualThread,
            limit,
            unsafe,
            deadline,
            () -> {
              LoggerFactory.getLogger(IngestionConfiguration.class)
                  .error(
                      "Settlement batch deadline expired with unfinished writes. Terminating before replay.");
              Runtime.getRuntime().halt(1);
            });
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
