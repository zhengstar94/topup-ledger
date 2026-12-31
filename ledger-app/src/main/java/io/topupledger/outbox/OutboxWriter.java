package io.topupledger.outbox;

import io.topupledger.common.Json;
import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Appends an outbox event inside the caller's business transaction (never in its own). */
@Component
public class OutboxWriter {

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final Json json;

    public OutboxWriter(JdbcTemplate jdbc, Clock clock, Json json) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.json = json;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID append(String eventType, String businessId, long walletId, Map<String, Object> payload) {
        UUID eventId = UUID.randomUUID();
        Instant now = clock.instant();
        jdbc.update(
                "INSERT INTO outbox_event (event_id, event_type, business_id, wallet_id, payload, status, "
                        + "next_attempt_at, created_at) VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?)",
                eventId, eventType, businessId, walletId, json.write(payload), Times.odt(now), Times.odt(now));
        return eventId;
    }
}
