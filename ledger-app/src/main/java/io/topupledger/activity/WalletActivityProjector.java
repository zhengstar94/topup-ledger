package io.topupledger.activity;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumer-side effect of an event: one wallet activity line. The de-duplication record and the
 * activity line are written in one transaction, so a redelivered event changes nothing but a counter.
 */
@Service
public class WalletActivityProjector {

    private static final Logger log = LoggerFactory.getLogger(WalletActivityProjector.class);

    public enum Applied { RECORDED, DUPLICATE, SKIPPED_INVALID }

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final Clock clock;

    public WalletActivityProjector(JdbcTemplate jdbc, ObjectMapper mapper, Clock clock) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.clock = clock;
    }

    @Transactional
    public Applied apply(String value, String topic, int partition, long offset) {
        UUID eventId;
        long eventSeq;
        long walletId;
        String eventType;
        String businessId;
        long amount;
        String currency;
        Instant occurredAt;
        try {
            JsonNode node = mapper.readTree(value);
            eventId = UUID.fromString(node.required("eventId").asText());
            eventSeq = node.required("eventSeq").asLong();
            walletId = node.required("walletId").asLong();
            eventType = node.required("eventType").asText();
            businessId = node.required("businessId").asText();
            occurredAt = Instant.parse(node.required("occurredAt").asText());
            amount = node.required("payload").required("amount").asLong();
            currency = node.required("payload").required("currency").asText();
        } catch (Exception e) {
            // A record that is not one of our events can never become valid; skip it instead of blocking.
            log.warn("Skipping unreadable record {}-{}@{}: {}", topic, partition, offset, e.toString());
            return Applied.SKIPPED_INVALID;
        }
        long delta = switch (eventType) {
            case "TOPUP_SUCCEEDED", "TRANSFER_IN" -> amount;
            case "TOPUP_REVERSED", "TRANSFER_OUT" -> -amount;
            default -> 0;
        };
        Instant now = clock.instant();
        Integer deliveries = jdbc.queryForObject(
                """
                INSERT INTO consumed_event (event_id, first_topic, first_partition, first_offset, consumed_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO UPDATE SET delivery_count = consumed_event.delivery_count + 1
                RETURNING delivery_count
                """,
                Integer.class, eventId, topic, partition, offset, Times.odt(now));
        if (deliveries == null || deliveries > 1) {
            log.info("Duplicate delivery #{} of event {} ignored", deliveries, eventId);
            return Applied.DUPLICATE;
        }
        jdbc.update(
                """
                INSERT INTO wallet_activity (event_id, event_seq, wallet_id, event_type, business_id, amount_delta,
                    currency, occurred_at, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                eventId, eventSeq, walletId, eventType, businessId, delta, currency, Times.odt(occurredAt),
                Times.odt(now));
        return Applied.RECORDED;
    }
}
