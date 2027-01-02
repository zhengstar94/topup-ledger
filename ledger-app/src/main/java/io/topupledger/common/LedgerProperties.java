package io.topupledger.common;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ledger")
public record LedgerProperties(
        String currency,
        String callbackUrl,
        CallbackSignature callbackSignature,
        OpsAuth opsAuth,
        Channel channel,
        Idempotency idempotency,
        Topup topup,
        Scheduling scheduling,
        Kafka kafka,
        Outbox outbox,
        FaultInjection faultInjection) {

    public LedgerProperties {
        if (callbackSignature == null) {
            throw new IllegalArgumentException("ledger.callback-signature must be configured");
        }
        if (opsAuth == null) {
            throw new IllegalArgumentException("ledger.ops-auth must be configured");
        }
    }

    public record CallbackSignature(boolean enabled, String secret, Duration maxSkew) {

        public static final int MIN_SECRET_BYTES = 16;

        public CallbackSignature {
            if (enabled) {
                if (secret == null || secret.isBlank()
                        || secret.getBytes(StandardCharsets.UTF_8).length < MIN_SECRET_BYTES) {
                    throw new IllegalArgumentException(
                            "ledger.callback-signature.secret must be non-blank and at least "
                                    + MIN_SECRET_BYTES
                                    + " UTF-8 bytes when callback signature verification is enabled");
                }
                if (maxSkew == null || maxSkew.compareTo(Duration.ofSeconds(1)) < 0) {
                    throw new IllegalArgumentException(
                            "ledger.callback-signature.max-skew must be >= 1s when callback signature verification is enabled");
                }
            }
        }
    }

    public record OpsAuth(boolean enabled, Map<String, String> tokens) {

        public static final int MIN_TOKEN_BYTES = 16;
        private static final Pattern OPERATOR_ID_PATTERN =
                Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$");

        public OpsAuth {
            if (enabled) {
                if (tokens == null || tokens.isEmpty()) {
                    throw new IllegalArgumentException(
                            "ledger.ops-auth.tokens must not be empty when ops-auth is enabled");
                }
                Set<String> seenTokens = new HashSet<>();
                for (Map.Entry<String, String> entry : tokens.entrySet()) {
                    String operatorId = entry.getKey();
                    String token = entry.getValue();
                    if (operatorId == null || !OPERATOR_ID_PATTERN.matcher(operatorId).matches()) {
                        throw new IllegalArgumentException(
                                "ledger.ops-auth.tokens contains invalid operatorId: " + operatorId);
                    }
                    if (token == null || token.isBlank()
                            || token.getBytes(StandardCharsets.UTF_8).length < MIN_TOKEN_BYTES) {
                        throw new IllegalArgumentException(
                                "ledger.ops-auth.tokens[" + operatorId + "] must be non-blank and at least "
                                        + MIN_TOKEN_BYTES + " UTF-8 bytes");
                    }
                    if (!seenTokens.add(token)) {
                        throw new IllegalArgumentException(
                                "ledger.ops-auth.tokens maps the same token to multiple distinct operatorIds");
                    }
                }
                tokens = Map.copyOf(tokens);
            } else {
                tokens = Map.of();
            }
        }
    }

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
