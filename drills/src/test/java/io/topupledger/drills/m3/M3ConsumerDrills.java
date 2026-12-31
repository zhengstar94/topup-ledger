package io.topupledger.drills.m3;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxEnvelope;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxRelay.Result;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m3")
class M3ConsumerDrills extends M3Base {

    @Test
    @Drill(milestone = "m3", scenario = "m3-05-duplicate-late-out-of-order-messages",
            title = "Records arrive reversed, three times each, mixed with garbage, and the originals arrive last: every event is applied once",
            injectionPoint = "drill produces to the real Kafka topic directly")
    void duplicateLateOutOfOrder() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        long other = env.api.createWallet(CLIENT);

        report.step("Business activity on one wallet: +1000 top-up, +500 top-up, -300 transfer out, "
                + "-500 reversal of the second top-up. No relay run yet, so nothing is in Kafka");
        fund(wallet, 1_000);
        FundedTopup second = fund(wallet, 500);
        assertThat(env.api.post(CLIENT, key(), "/api/transfers",
                Map.of("fromWalletId", wallet, "toWalletId", other, "amount", 300)).status()).isEqualTo(201);
        assertThat(env.api.post(CLIENT, key(), "/api/topups/" + second.topupId() + "/reversals", null).status())
                .isEqualTo(201);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(700);

        List<Map<String, Object>> events = env.db.rows("SELECT id, event_id, event_type, business_id, wallet_id, "
                + "payload, created_at FROM outbox_event WHERE wallet_id IN (?, ?) ORDER BY id", wallet, other);
        assertThat(events).hasSize(5);

        report.step("Produce the 5 events to the topic in reverse order, three times over, with an unreadable "
                + "record in between");
        Properties props = new Properties();
        props.put("bootstrap.servers", DrillConfig.KAFKA_BOOTSTRAP);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        List<Map<String, Object>> reversed = new ArrayList<>(events);
        Collections.reverse(reversed);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int round = 0; round < 3; round++) {
                for (Map<String, Object> e : reversed) {
                    UUID eventId = (UUID) e.get("event_id");
                    ProducerRecord<String, String> record = new ProducerRecord<>(env.topic(),
                            String.valueOf(e.get("wallet_id")),
                            OutboxEnvelope.build(eventId, ((Number) e.get("id")).longValue(),
                                    (String) e.get("event_type"), (String) e.get("business_id"),
                                    ((Number) e.get("wallet_id")).longValue(),
                                    ((Timestamp) e.get("created_at")).toInstant(), (String) e.get("payload")));
                    record.headers().add(OutboxEnvelope.HEADER_EVENT_ID,
                            eventId.toString().getBytes(StandardCharsets.UTF_8));
                    producer.send(record).get();
                }
                producer.send(new ProducerRecord<>(env.topic(), String.valueOf(wallet), "not an event")).get();
            }
        }
        awaitTrue("15 early deliveries consumed", () -> env.db.count(
                "SELECT COALESCE(SUM(c.delivery_count), 0) FROM consumed_event c JOIN outbox_event o "
                        + "ON o.event_id = c.event_id WHERE o.wallet_id IN (?, ?)", wallet, other) >= 15);

        report.step("Now the relay delivers the originals, late");
        assertThat(runRelay()).extracting(Outcome::result).containsOnly(Result.SENT).hasSize(5);
        awaitTrue("20 deliveries consumed", () -> env.db.count(
                "SELECT COALESCE(SUM(c.delivery_count), 0) FROM consumed_event c JOIN outbox_event o "
                        + "ON o.event_id = c.event_id WHERE o.wallet_id IN (?, ?)", wallet, other) >= 20);

        report.step("Each event has 4 deliveries and exactly one activity line; the feed adds up to the balance");
        assertThat(report.query("deliveries per event",
                "SELECT o.event_type, c.delivery_count, (SELECT COUNT(*) FROM wallet_activity a "
                        + "WHERE a.event_id = o.event_id) AS activity_lines FROM outbox_event o "
                        + "JOIN consumed_event c ON c.event_id = o.event_id WHERE o.wallet_id IN (?, ?) "
                        + "ORDER BY o.id", wallet, other))
                .hasSize(5).allSatisfy(r -> assertThat(r).containsEntry("delivery_count", 4)
                        .containsEntry("activity_lines", 1L));
        assertThat(report.query("feed total vs ledger balance",
                "SELECT (SELECT SUM(amount_delta) FROM wallet_activity WHERE wallet_id = ?) AS feed_total, "
                        + "(SELECT balance FROM wallet WHERE account_id = ?) AS balance", wallet, wallet).get(0))
                .containsEntry("feed_total", new java.math.BigDecimal(700)).containsEntry("balance", 700L);

        report.step("The activity feed is in business order although the records arrived reversed");
        Resp feed = env.api.get(CLIENT, "/api/wallets/" + wallet + "/activity");
        assertThat(feed.status()).isEqualTo(200);
        assertThat(feed.body().findValuesAsText("eventType"))
                .containsExactly("TOPUP_SUCCEEDED", "TOPUP_SUCCEEDED", "TRANSFER_OUT", "TOPUP_REVERSED");
        assertThat(feed.body().findValues("amountDelta").stream().map(n -> n.asLong()).toList())
                .containsExactly(1_000L, 500L, -300L, -500L);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(700);
        assertThat(env.api.balance(CLIENT, other)).isEqualTo(300);
    }
}
