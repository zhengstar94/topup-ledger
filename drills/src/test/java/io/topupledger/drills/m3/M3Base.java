package io.topupledger.drills.m3;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.DrillBase;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.Outcome;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;

/** M3 drills run with the real Kafka: own topic and consumer group per drill class. */
abstract class M3Base extends DrillBase {

    protected static final Duration PAST_CLAIM_TTL = Duration.ofSeconds(61);

    @Override
    protected Map<String, Object> extraAppProperties() {
        return Map.of("ledger.kafka.enabled", true);
    }

    /** Events left over from earlier scenarios of the same class are delivered before a scenario starts. */
    @BeforeEach
    void deliverLeftovers() {
        env.clock.advance(Duration.ofMinutes(10));
        for (int i = 0; i < 20 && !relay().runOnce().isEmpty(); i++) {
            // keep going until nothing is claimable
        }
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status IN ('PENDING', 'CLAIMED')"))
                .as("undelivered events left over from earlier scenarios").isZero();
    }

    protected OutboxRelay relay() {
        return env.bean(OutboxRelay.class);
    }

    protected List<Outcome> runRelay() {
        List<Outcome> outcomes = relay().runOnce();
        report.observe("relay run", outcomes.stream()
                .map(o -> o.result() + " attempt=" + o.attempt() + (o.detail() == null ? "" : " (" + o.detail() + ")"))
                .toList());
        return outcomes;
    }

    protected Map<String, Object> event(String businessId, String eventType) {
        return env.db.row("SELECT event_id, status, attempts, replay_count, claim_token, claim_expires_at, "
                + "last_error FROM outbox_event WHERE business_id = ? AND event_type = ?", businessId, eventType);
    }

    protected Map<String, Object> event(String ref) {
        return event(ref, "TOPUP_SUCCEEDED");
    }

    /** Consumer-side facts for one business ID: activity lines and Kafka deliveries seen. */
    protected Map<String, Object> consumed(String businessId) {
        return env.db.row(
                """
                SELECT (SELECT COUNT(*) FROM wallet_activity a WHERE a.business_id = ?) AS activity_lines,
                       (SELECT COALESCE(SUM(c.delivery_count), 0) FROM consumed_event c
                          JOIN outbox_event o ON o.event_id = c.event_id WHERE o.business_id = ?) AS deliveries
                """, businessId, businessId);
    }

    protected void awaitDeliveries(String businessId, long deliveries) {
        awaitTrue(deliveries + " Kafka deliveries consumed for " + businessId,
                () -> ((Number) consumed(businessId).get("deliveries")).longValue() >= deliveries);
    }
}
