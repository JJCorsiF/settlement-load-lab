package dev.joaocorsi.settlementlab;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
class LocalKafkaConfiguration {
    @Bean
    NewTopic settlementEvents() {
        return TopicBuilder.name("synthetic-settlement-events").partitions(1).replicas(1).build();
    }
}
