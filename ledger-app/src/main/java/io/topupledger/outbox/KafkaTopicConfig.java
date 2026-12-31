package io.topupledger.outbox;

import io.topupledger.common.LedgerProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "ledger.kafka.enabled", havingValue = "true")
public class KafkaTopicConfig {

    @Bean
    public NewTopic walletEventsTopic(LedgerProperties properties) {
        return TopicBuilder.name(properties.kafka().topic()).partitions(properties.kafka().partitions())
                .replicas(1).build();
    }
}
