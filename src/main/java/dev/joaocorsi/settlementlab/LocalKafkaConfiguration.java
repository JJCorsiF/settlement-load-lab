package dev.joaocorsi.settlementlab;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;

@Configuration(proxyBeanMethods = false)
class LocalKafkaConfiguration {
    @Bean
    NewTopic settlementEvents(@Value("${settlement.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).build();
    }

    @Bean
    CommonContainerStoppingErrorHandler stopOnBatchFailure() {
        return new CommonContainerStoppingErrorHandler();
    }
}
