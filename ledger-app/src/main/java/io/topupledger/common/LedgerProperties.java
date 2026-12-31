package io.topupledger.common;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ledger")
public record LedgerProperties(
        String currency,
        String callbackUrl,
        Channel channel,
        Idempotency idempotency,
        Topup topup,
        Scheduling scheduling,
        Kafka kafka,
        Outbox outbox,
        FaultInjection faultInjection) {

    public record Channel(String baseUrl, Duration connectTimeout, Duration readTimeout) {}

    public record Idempotency(Duration lease) {}

    public record Topup(int maxResends, Inquiry inquiry) {
        public record Inquiry(Duration unackedInterval, Duration ackedInterval, int batchSize) {}
    }

    /**
     * Timer settings. {@code outboxMaxBatchesPerRound} and {@code outboxMaxRoundDuration} bound one
     * continuous outbox drain round so a large backlog cannot monopolize the process forever.
     */
    public record Scheduling(
            boolean enabled,
            Duration inquiryDelay,
            Duration outboxDelay,
            int outboxMaxBatchesPerRound,
            Duration outboxMaxRoundDuration) {}

    public record Kafka(boolean enabled, String topic, int partitions) {}

    /**
     * Outbox relay settings. {@code sentWritebackBatchSize} bounds how many healthy ACK'd SENT
     * write-backs may be flushed together; {@code 1} keeps per-row immediate write-back.
     *
     * <p>When the property is omitted ({@code null}), the effective default is
     * {@code min(10, batchSize)} so a smaller {@code batch-size} still starts cleanly. An
     * explicitly configured value must be {@code >= 1} and {@code <= batchSize}; illegal values
     * are rejected. Spring Boot 3.4 nested record binding allows only one constructor, so there
     * is no old-arity overload (Phase 1 tests pass an explicit {@code 10}).
     */
    public record Outbox(
            int batchSize,
            Duration claimTtl,
            int maxAttempts,
            Duration backoffBase,
            Duration sendTimeout,
            Integer sentWritebackBatchSize) {

        public static final int DEFAULT_SENT_WRITEBACK_BATCH_SIZE = 10;

        public Outbox {
            if (sentWritebackBatchSize == null) {
                sentWritebackBatchSize = Math.min(DEFAULT_SENT_WRITEBACK_BATCH_SIZE, batchSize);
            } else if (sentWritebackBatchSize < 1 || sentWritebackBatchSize > batchSize) {
                throw new IllegalArgumentException(
                        "ledger.outbox.sent-writeback-batch-size must be >= 1 and <= batch-size, got "
                                + sentWritebackBatchSize + " (batch-size=" + batchSize + ")");
            }
        }
    }

    public record FaultInjection(boolean enabled) {}
}
