package io.topupledger.drills.m6;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.m5.M5Base;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.Outcome;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;

/** M6 drills run with the real Kafka and read the application's metrics over HTTP. */
public abstract class M6Base extends M5Base {

    protected static final String METRICS = "/api/ops/metrics";

    @Override
    protected Map<String, Object> extraAppProperties() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("ledger.kafka.enabled", true);
        // a send to a broker that is down fails within a few seconds instead of the default ten
        props.put("spring.kafka.producer.properties.max.block.ms", 2000);
        props.put("spring.kafka.producer.properties.request.timeout.ms", 1500);
        props.put("spring.kafka.producer.properties.delivery.timeout.ms", 2000);
        props.put("ledger.outbox.send-timeout", "4s");
        return props;
    }

    /** Events left over from earlier scenarios of the same class are delivered before a scenario starts. */
    @BeforeEach
    void deliverLeftovers() {
        env.clock.advance(Duration.ofMinutes(10));
        deliverAll();
        assertThat(env.db.count("SELECT COUNT(*) FROM outbox_event WHERE status <> 'SENT'"))
                .as("unsent events left over from earlier scenarios").isZero();
    }

    protected OutboxRelay relay() {
        return env.bean(OutboxRelay.class);
    }

    protected void deliverAll() {
        for (int i = 0; i < 20 && !relay().runOnce().isEmpty(); i++) {
            // until nothing is claimable
        }
    }

    protected List<Outcome> runRelay() {
        List<Outcome> outcomes = relay().runOnce();
        report.observe("relay run", outcomes.stream()
                .map(o -> o.eventId() + " " + o.result() + " attempt=" + o.attempt()
                        + (o.detail() == null ? "" : " (" + o.detail() + ")")).toList());
        return outcomes;
    }

    /** GET /api/ops/metrics, recorded in the report under the given label. */
    protected JsonNode metrics(String label) {
        Resp r = env.api.http().send("GET", METRICS, Map.of(), null);
        assertThat(r.status()).isEqualTo(200);
        report.observe("metrics " + label, r.raw());
        return r.body();
    }

    protected static long outbox(JsonNode metrics, String name) {
        return metrics.get("outbox").get(name).asLong();
    }

    protected static long recon(JsonNode metrics, String name) {
        return metrics.get("reconciliation").get(name).asLong();
    }

    /** Asserts the five outbox figures at once. */
    protected void assertOutbox(JsonNode m, long pending, long claimed, long manual, long unsent, long oldestAge) {
        Map<String, Long> actual = new LinkedHashMap<>();
        for (String name : List.of("outbox_pending_count", "outbox_claimed_count",
                "outbox_needs_manual_replay_count", "outbox_unsent_total_count",
                "outbox_oldest_unsent_age_seconds")) {
            actual.put(name, outbox(m, name));
        }
        Map<String, Long> expected = new LinkedHashMap<>();
        expected.put("outbox_pending_count", pending);
        expected.put("outbox_claimed_count", claimed);
        expected.put("outbox_needs_manual_replay_count", manual);
        expected.put("outbox_unsent_total_count", unsent);
        expected.put("outbox_oldest_unsent_age_seconds", oldestAge);
        assertThat(actual).isEqualTo(expected);
    }

    protected List<Map<String, Object>> events(List<String> refs) {
        return env.db.rows("SELECT event_id::text AS event_id, business_id, event_type, status, attempts, replay_count, "
                + "last_error, created_at, sent_at FROM outbox_event WHERE business_id = ANY (?) ORDER BY id",
                (Object) refs.toArray(new String[0]));
    }

    /** One activity line per event ID, read from the consumer's tables. */
    protected List<Map<String, Object>> activityPerEvent(List<String> eventIds) {
        return env.db.rows(
                """
                SELECT o.event_id::text AS event_id, o.status,
                       (SELECT COUNT(*) FROM wallet_activity a WHERE a.event_id = o.event_id) AS activity_lines,
                       (SELECT c.delivery_count FROM consumed_event c WHERE c.event_id = o.event_id) AS deliveries
                  FROM outbox_event o WHERE o.event_id::text = ANY (?) ORDER BY o.id
                """, (Object) eventIds.toArray(new String[0]));
    }

    protected void awaitConsumed(List<String> eventIds) {
        awaitTrue("every event consumed: " + eventIds, () -> activityPerEvent(eventIds).stream()
                .allMatch(r -> ((Number) r.get("activity_lines")).longValue() == 1));
    }
}
