package io.topupledger.drills.m4;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** One business ID followed through request, entries, Kafka message and reconciliation. Uses the real Kafka. */
@Tag("m4")
class M4TraceDrills extends M4Base {

    @Override
    protected Map<String, Object> extraAppProperties() {
        return Map.of("ledger.kafka.enabled", true);
    }

    private void deliverAll() {
        OutboxRelay relay = env.bean(OutboxRelay.class);
        for (int i = 0; i < 20 && !relay.runOnce().isEmpty(); i++) {
            // until nothing is claimable
        }
    }

    /** Reads the whole drill topic straight from Kafka and returns the records whose header names the business ID. */
    private List<Map<String, Object>> kafkaRecordsFor(String businessId) {
        Properties props = new Properties();
        props.put("bootstrap.servers", DrillConfig.KAFKA_BOOTSTRAP);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("enable.auto.commit", "false");
        List<Map<String, Object>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(env.topic()).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline
                    && partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(300))) {
                    Map<String, String> headers = new LinkedHashMap<>();
                    for (Header h : r.headers()) {
                        headers.put(h.key(), new String(h.value(), StandardCharsets.UTF_8));
                    }
                    if (businessId.equals(headers.get("business_id"))) {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("partition", r.partition());
                        m.put("offset", r.offset());
                        m.put("key", r.key());
                        m.put("headers", headers);
                        found.add(m);
                    }
                }
            }
        }
        return found;
    }

    @Test
    @Drill(milestone = "m4", scenario = "m4-10-one-business-id-traces-the-whole-chain",
            title = "One business ID links the request, the order, the entries, the outbox event, the Kafka "
                    + "message headers, the wallet activity and the reconciliation judgment")
    void traceByBusinessId() {
        long wallet = env.api.createWallet(CLIENT);
        String idemKey = key();
        Resp created = env.api.topup(CLIENT, idemKey, wallet, 1_800, channel);
        assertThat(created.status()).isEqualTo(201);
        String ref = created.body().get("merchantReference").asText();
        report.step("Top-up " + ref + ": request -> PENDING order -> channel success -> posting -> outbox event");
        channelSucceeds(ref);
        deliverCallback(ref);

        report.step("Relay delivers through the real Kafka; the consumer writes the wallet activity");
        deliverAll();
        awaitTrue("activity line for " + ref,
                () -> env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE business_id = ?", ref) == 1);

        report.step("Reverse the top-up (a second business step tied to the same business ID) and deliver");
        Resp rev = env.api.post(CLIENT, key(), "/api/topups/" + topupId(ref) + "/reversals", null);
        assertThat(rev.body().get("status").asText()).isEqualTo("SUCCEEDED");
        String reversalRef = rev.body().get("reversalReference").asText();
        deliverAll();
        awaitTrue("two activity lines for " + ref,
                () -> env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE business_id = ?", ref) == 2);

        report.step("Reconcile the day");
        env.simApi.generateSettlement(channel, day, null);
        long batch = importNew(channel, day);

        report.step("Read the topic directly from Kafka: the message headers carry the business ID");
        List<Map<String, Object>> records = kafkaRecordsFor(ref);
        report.observe("Kafka records with header business_id=" + ref, records);
        assertThat(records).hasSize(2);
        List<String> eventIdsInKafka = new ArrayList<>();
        for (Map<String, Object> r : records) {
            @SuppressWarnings("unchecked")
            Map<String, String> headers = (Map<String, String>) r.get("headers");
            assertThat(headers).containsKeys("event_id", "event_type", "business_id");
            assertThat(r.get("key")).isEqualTo(String.valueOf(wallet));
            eventIdsInKafka.add(headers.get("event_id"));
        }

        report.step("GET /api/ops/trace/" + ref + " returns the whole chain in one answer");
        Resp trace = env.api.get(CLIENT, "/api/ops/trace/" + ref);
        assertThat(trace.status()).isEqualTo(200);
        JsonNode t = trace.body();
        report.observe("trace (measured)", Map.of("raw", trace.raw()));

        assertThat(t.get("requests").get(0).get("idempotency_key").asText()).isEqualTo(idemKey);
        assertThat(t.get("requests").get(0).get("operation").asText()).isEqualTo("TOPUP");
        assertThat(t.get("requests")).hasSize(2);
        assertThat(t.get("topupOrders")).hasSize(1);
        assertThat(t.get("topupOrders").get(0).get("merchant_reference").asText()).isEqualTo(ref);
        assertThat(t.get("topupOrders").get(0).get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(t.get("reversalOrders")).hasSize(1);
        assertThat(texts(t.get("relatedBusinessIds"))).containsExactly(ref, reversalRef);
        assertThat(t.get("ledgerTransactions").findValuesAsText("type")).containsExactly("TOPUP", "REVERSAL");
        assertThat(t.get("ledgerEntries")).hasSize(4);
        assertThat(t.get("outboxEvents").findValuesAsText("event_type"))
                .containsExactly("TOPUP_SUCCEEDED", "TOPUP_REVERSED");
        assertThat(t.get("outboxEvents").findValuesAsText("status")).containsOnly("SENT");
        assertThat(t.get("consumedMessages")).hasSize(2);
        assertThat(t.get("consumedMessages").findValuesAsText("event_id"))
                .containsExactlyInAnyOrderElementsOf(eventIdsInKafka);
        assertThat(t.get("consumedMessages").findValuesAsText("kafka_topic")).containsOnly(env.topic());
        assertThat(t.get("consumedMessages").findValues("amount_delta").stream().map(JsonNode::asLong).toList())
                .containsExactly(1_800L, -1_800L);
        JsonNode j = t.get("reconciliationJudgments");
        assertThat(j).hasSize(1);
        assertThat(j.get(0).get("judgment").get("batchId").asLong()).isEqualTo(batch);
        assertThat(j.get(0).get("judgment").get("judgmentType").asText()).isEqualTo("MATCHED");
        assertThat(texts(j.get(0).get("judgment").get("notes"))).containsExactly("INTERNALLY_REVERSED");
        assertThat(j.get(0).get("fileLines")).hasSize(1);

        report.step("The same ID is present in every table of the chain");
        assertThat(report.query("business ID across tables",
                """
                SELECT (SELECT COUNT(*) FROM topup_order WHERE merchant_reference = ?) AS orders,
                       (SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?) AS entries,
                       (SELECT COUNT(*) FROM outbox_event WHERE business_id = ?) AS outbox_events,
                       (SELECT COUNT(*) FROM wallet_activity WHERE business_id = ?) AS activity_lines,
                       (SELECT COUNT(*) FROM recon_file_line WHERE merchant_reference = ?) AS file_lines,
                       (SELECT COUNT(*) FROM recon_judgment WHERE merchant_reference = ?) AS judgments
                """, ref, ref, ref, ref, ref, ref).get(0))
                .containsEntry("orders", 1L).containsEntry("outbox_events", 2L)
                .containsEntry("activity_lines", 2L).containsEntry("file_lines", 1L).containsEntry("judgments", 1L);

        report.step("Tracing by the reversal reference leads to the same chain; an unknown ID gives 404");
        Resp byReversal = env.api.get(CLIENT, "/api/ops/trace/" + reversalRef);
        assertThat(byReversal.status()).isEqualTo(200);
        assertThat(byReversal.body().get("topupOrders").get(0).get("merchant_reference").asText()).isEqualTo(ref);
        assertThat(env.api.get(CLIENT, "/api/ops/trace/" + UUID.randomUUID()).status()).isEqualTo(404);
    }
}
