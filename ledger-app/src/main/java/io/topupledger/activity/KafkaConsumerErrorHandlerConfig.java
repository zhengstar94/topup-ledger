package io.topupledger.activity;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Fail-closed Kafka consumer error handling: block and retry indefinitely on unexpected
 * listener failures instead of skipping the record and advancing the offset.
 *
 * <p>Invalid JSON still returns {@code SKIPPED_INVALID} from
 * {@link WalletActivityProjector} and is not an error-handler path.
 */
@Configuration
@ConditionalOnProperty(name = "ledger.kafka.enabled", havingValue = "true")
public class KafkaConsumerErrorHandlerConfig {

    @Bean
    public CommonErrorHandler kafkaConsumerErrorHandler(
            @Value("${ledger.kafka.consumer-retry-interval:1s}") Duration consumerRetryInterval) {
        if (consumerRetryInterval == null || consumerRetryInterval.isNegative() || consumerRetryInterval.isZero()
                || consumerRetryInterval.toMillis() <= 0) {
            throw new IllegalArgumentException(
                    "ledger.kafka.consumer-retry-interval must be > 0ms, got " + consumerRetryInterval);
        }
        ConsumerRecordRecoverer recoverer = (ConsumerRecord<?, ?> record, Exception exception) -> {
            throw new IllegalStateException(
                    "fail-closed recoverer invoked unexpectedly for "
                            + record.topic() + "-" + record.partition() + "@" + record.offset()
                            + "; refusing to skip or advance offset",
                    exception);
        };
        DefaultErrorHandler handler = new DefaultErrorHandler(
                recoverer, new FixedBackOff(consumerRetryInterval.toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS));
        // Empty map + defaultRetryable=true: do not inherit Spring Kafka's default fatal classifications
        // that would bypass retry and fall through to the recoverer / seek-skip path.
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
