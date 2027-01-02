package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.drills.support.Db;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.GlobalLedgerAudit;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.outbox.OutboxRelay;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Fail-closed consumer error handling: configuration wiring plus a deterministic real PG + Kafka
 * DB-fault recovery path. Independent of the 53 milestone drills and the other special suites.
 */
@Tag("consumer-dbfault-regression")
class ConsumerDbFaultRegressionTests {

    private static final String CLIENT = "consumer-dbfault-client";
    private static final String SEQ = "tmp_consumer_dbfault_attempt_seq";
    private static final String FN = "tmp_consumer_dbfault_block_wallet_activity";
    private static final String TRG = "tmp_trg_consumer_dbfault_block_wallet_activity";

    @Test
    void failClosedErrorHandlerWiredAndRejectsNonPositiveInterval() {
        try (DrillEnv env = DrillEnv.start(Map.of("ledger.kafka.enabled", true))) {
            CommonErrorHandler common = env.bean(CommonErrorHandler.class);
            assertThat(common).as("CommonErrorHandler bean").isInstanceOf(DefaultErrorHandler.class);
            DefaultErrorHandler handler = (DefaultErrorHandler) common;

            KafkaListenerEndpointRegistry registry = env.bean(KafkaListenerEndpointRegistry.class);
            assertThat(registry.getListenerContainers()).isNotEmpty();
            MessageListenerContainer container = registry.getListenerContainers().iterator().next();
            assertThat(container).isInstanceOf(AbstractMessageListenerContainer.class);
            assertThat(((AbstractMessageListenerContainer<?, ?>) container).getCommonErrorHandler())
                    .as("listener container CommonErrorHandler")
                    .isSameAs(common);

            BackOff backOff = readBackOff(handler);
            assertThat(backOff).isInstanceOf(FixedBackOff.class);
            FixedBackOff fixed = (FixedBackOff) backOff;
            assertThat(fixed.getInterval()).isEqualTo(1000L);
            assertThat(fixed.getMaxAttempts()).isEqualTo(FixedBackOff.UNLIMITED_ATTEMPTS);

            Map<?, ?> classifications = readClassifications(handler);
            assertThat(classifications).as("non-retryable classification map").isEmpty();
            assertThat(readDefaultRetryable(handler)).as("default classification retryable").isTrue();

            BiConsumer<ConsumerRecord<?, ?>, Exception> recoverer = readRecoverer(handler);
            ConsumerRecord<String, String> probe = new ConsumerRecord<>(env.topic(), 0, 0L, "k", "v");
            assertThatThrownBy(() -> recoverer.accept(probe, new RuntimeException("boom")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("fail-closed recoverer");

            // Strict JSON validation: non-integral fields and unknown eventType must return SKIPPED_INVALID
            // and never write consumed_event or wallet_activity.
            io.topupledger.activity.WalletActivityProjector projector =
                    env.bean(io.topupledger.activity.WalletActivityProjector.class);
            List<String> invalidPayloads = List.of(
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":\"abc\",\"walletId\":1,"
                            + "\"eventType\":\"TOPUP_SUCCEEDED\",\"businessId\":\"B1\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":100,\"currency\":\"USD\"}}",
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":null,\"walletId\":1,"
                            + "\"eventType\":\"TOPUP_SUCCEEDED\",\"businessId\":\"B2\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":100,\"currency\":\"USD\"}}",
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":1,\"walletId\":\"bad\","
                            + "\"eventType\":\"TOPUP_SUCCEEDED\",\"businessId\":\"B3\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":100,\"currency\":\"USD\"}}",
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":1,\"walletId\":1,"
                            + "\"eventType\":\"TOPUP_SUCCEEDED\",\"businessId\":\"B4\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":\"100\",\"currency\":\"USD\"}}",
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":1,\"walletId\":1,"
                            + "\"eventType\":\"TOPUP_SUCCEEDED\",\"businessId\":\"B5\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":12.5,\"currency\":\"USD\"}}",
                    "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventSeq\":1,\"walletId\":1,"
                            + "\"eventType\":\"UNKNOWN_EVENT_TYPE\",\"businessId\":\"B6\","
                            + "\"occurredAt\":\"2030-03-10T10:00:00Z\",\"payload\":{\"amount\":100,\"currency\":\"USD\"}}");
            for (int i = 0; i < invalidPayloads.size(); i++) {
                assertThat(projector.apply(invalidPayloads.get(i), env.topic(), 0, i))
                        .as("invalid payload #" + i)
                        .isEqualTo(io.topupledger.activity.WalletActivityProjector.Applied.SKIPPED_INVALID);
            }
            assertThat(env.db.count("SELECT COUNT(*) FROM consumed_event")).isZero();
            assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity")).isZero();
        }

        assertThatThrownBy(() -> DrillEnv.start(Map.of(
                        "ledger.kafka.enabled", true,
                        "ledger.kafka.consumer-retry-interval", "0ms")))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("ledger.kafka.consumer-retry-interval must be > 0ms, got PT0S");

        assertThatThrownBy(() -> DrillEnv.start(Map.of(
                        "ledger.kafka.enabled", true,
                        "ledger.kafka.consumer-retry-interval", "-1s")))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void dbFaultBlocksOffsetThenRecoversAfterTriggerRemoved() {
        try (DrillEnv env = DrillEnv.start(Map.of("ledger.kafka.enabled", true))) {
            String consumerGroup = "wallet-activity-" + env.runId;
            long wallet = env.api.createWallet(CLIENT);
            String channel = env.newChannel();
            String eventId1 = null;
            String eventId2 = null;
            RecordPos pos1 = null;
            RecordPos pos2Blocked = null;

            installFault(env.db, wallet);
            try {
                String key1 = "key-" + UUID.randomUUID();
                Resp r1 = env.api.topup(CLIENT, key1, wallet, 1500L, channel);
                assertThat(r1.status()).isEqualTo(201);
                String ref1 = r1.body().get("merchantReference").asText();
                env.simApi.complete(channel, ref1, "SUCCEEDED", null);
                assertThat(env.simApi.callback(channel, ref1, 1)).containsExactly("APPLIED_SUCCEEDED");
                runRelayUntilSent(env, ref1);

                Map<String, Object> out1 = env.db.row(
                        "SELECT event_id::text AS event_id, status FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                        ref1);
                assertThat(out1.get("status")).isEqualTo("SENT");
                eventId1 = (String) out1.get("event_id");

                pos1 = findRecord(env.topic(), eventId1);
                long x = pos1.offset();

                awaitSequenceAtLeast(env.db, 12, Duration.ofSeconds(60));

                String key2 = "key-" + UUID.randomUUID();
                Resp r2 = env.api.topup(CLIENT, key2, wallet, 2500L, channel);
                assertThat(r2.status()).isEqualTo(201);
                String ref2 = r2.body().get("merchantReference").asText();
                env.simApi.complete(channel, ref2, "SUCCEEDED", null);
                assertThat(env.simApi.callback(channel, ref2, 1)).containsExactly("APPLIED_SUCCEEDED");
                runRelayUntilSent(env, ref2);

                Map<String, Object> out2 = env.db.row(
                        "SELECT event_id::text AS event_id, status FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED'",
                        ref2);
                assertThat(out2.get("status")).isEqualTo("SENT");
                eventId2 = (String) out2.get("event_id");
                pos2Blocked = findRecord(env.topic(), eventId2);
                RecordPos pos2 = pos2Blocked;
                assertThat(pos2.partition()).isEqualTo(pos1.partition());
                assertThat(pos2.offset()).isGreaterThan(x);

                assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(4000L);
                assertThat(env.db.count(
                        "SELECT COUNT(*) FROM outbox_event WHERE business_id IN (?, ?) AND status = 'SENT'",
                        ref1, ref2)).isEqualTo(2);

                assertThat(env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId1))
                        .isZero();
                assertThat(env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId2))
                        .isZero();
                assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId1))
                        .isZero();
                assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId2))
                        .isZero();

                Long committedWhileBlocked = committedOffset(consumerGroup, env.topic(), pos1.partition());
                assertThat(committedWhileBlocked == null || committedWhileBlocked < x + 1)
                        .as("committed offset must not pass X during block; was %s (X=%s)", committedWhileBlocked, x)
                        .isTrue();

                long sequenceDuringBlock = sequenceValue(env.db);
                assertThat(sequenceDuringBlock).isGreaterThanOrEqualTo(12);

                long consumed1Blocked = env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId1);
                long consumed2Blocked = env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId2);
                long activity1Blocked = env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId1);
                long activity2Blocked = env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId2);
                long balanceBlocked = env.api.balance(CLIENT, wallet);
                System.out.println("CASE2_OBS blocked walletId=" + wallet
                        + " consumerGroup=" + consumerGroup
                        + " eventId1=" + eventId1
                        + " eventId2=" + eventId2
                        + " pos1=(" + pos1.partition() + "," + pos1.offset() + ")"
                        + " pos2=(" + pos2Blocked.partition() + "," + pos2Blocked.offset() + ")"
                        + " sequenceDuringBlock=" + sequenceDuringBlock
                        + " committedWhileBlocked=" + committedWhileBlocked
                        + " consumed_event1=" + consumed1Blocked
                        + " consumed_event2=" + consumed2Blocked
                        + " wallet_activity1=" + activity1Blocked
                        + " wallet_activity2=" + activity2Blocked
                        + " balance=" + balanceBlocked);
            } finally {
                dropFault(env.db);
            }

            List<Map<String, Object>> sent = env.db.rows(
                    """
                    SELECT event_id::text AS event_id, business_id, (payload::jsonb ->> 'amount')::bigint AS amount
                    FROM outbox_event
                    WHERE wallet_id = ? AND event_type = 'TOPUP_SUCCEEDED' AND status = 'SENT'
                    ORDER BY id
                    """,
                    wallet);
            assertThat(sent).hasSize(2);
            assertThat((String) sent.get(0).get("event_id")).isEqualTo(eventId1);
            assertThat((String) sent.get(1).get("event_id")).isEqualTo(eventId2);
            assertThat(((Number) sent.get(0).get("amount")).longValue()).isEqualTo(1500L);
            assertThat(((Number) sent.get(1).get("amount")).longValue()).isEqualTo(2500L);

            RecordPos pos2 = findRecord(env.topic(), eventId2);
            final String recoveredEventId1 = eventId1;
            final String recoveredEventId2 = eventId2;

            awaitTrue("both events projected after trigger removal", Duration.ofSeconds(90), () ->
                    env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", recoveredEventId1) == 1
                            && env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", recoveredEventId2) == 1);

            final RecordPos recoveredPos2 = pos2;
            awaitTrue("committed offset passed second record after recovery", Duration.ofSeconds(30), () -> {
                Long committed = committedOffset(consumerGroup, env.topic(), recoveredPos2.partition());
                return committed != null && committed >= recoveredPos2.offset() + 1;
            });
            Long committedAfter = committedOffset(consumerGroup, env.topic(), pos2.partition());
            assertThat(committedAfter)
                    .as("committed offset after recovery")
                    .isNotNull()
                    .isGreaterThanOrEqualTo(pos2.offset() + 1);

            assertThat(env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId1))
                    .isEqualTo(1);
            assertThat(env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId2))
                    .isEqualTo(1);
            assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId1))
                    .isEqualTo(1);
            assertThat(env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId2))
                    .isEqualTo(1);

            assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(4000L);
            Resp activity = env.api.get(CLIENT, "/api/wallets/" + wallet + "/activity");
            assertThat(activity.status()).isEqualTo(200);
            assertThat(activity.body().isArray()).isTrue();
            assertThat(activity.body().size()).isEqualTo(2);

            long consumed1After = env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId1);
            long consumed2After = env.db.count("SELECT COUNT(*) FROM consumed_event WHERE event_id = ?::uuid", eventId2);
            long activity1After = env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId1);
            long activity2After = env.db.count("SELECT COUNT(*) FROM wallet_activity WHERE event_id = ?::uuid", eventId2);
            long balanceAfter = env.api.balance(CLIENT, wallet);

            GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
            assertThat(audit.checks()).hasSize(28);
            assertThat(audit.checks().stream().filter(c -> !c.passed()).toList())
                    .as("global ledger audit violations")
                    .isEmpty();
            assertThat(audit.passed()).isTrue();

            System.out.println("CASE2_OBS recovered walletId=" + wallet
                    + " consumerGroup=" + consumerGroup
                    + " eventId1=" + eventId1
                    + " eventId2=" + eventId2
                    + " pos1=(" + pos1.partition() + "," + pos1.offset() + ")"
                    + " pos2=(" + pos2.partition() + "," + pos2.offset() + ")"
                    + " committedAfter=" + committedAfter
                    + " consumed_event1=" + consumed1After
                    + " consumed_event2=" + consumed2After
                    + " wallet_activity1=" + activity1After
                    + " wallet_activity2=" + activity2After
                    + " balance=" + balanceAfter
                    + " activityApiRows=" + activity.body().size()
                    + " globalAuditChecks=" + audit.checks().size()
                    + " globalAuditPassed=" + audit.passed());
        }
    }

    private static void installFault(Db db, long walletId) {
        db.owner().execute("CREATE SEQUENCE " + SEQ);
        db.owner().execute("GRANT USAGE, SELECT ON SEQUENCE " + SEQ + " TO " + DrillConfig.APP_USER);
        db.owner().execute(
                """
                CREATE OR REPLACE FUNCTION %s() RETURNS trigger AS $$
                BEGIN
                  IF NEW.wallet_id = %d AND NEW.event_type = 'TOPUP_SUCCEEDED' THEN
                    PERFORM nextval('%s');
                    RAISE EXCEPTION 'fault injection: blocking wallet_activity insert for wallet %% event_type %%',
                      NEW.wallet_id, NEW.event_type;
                  END IF;
                  RETURN NEW;
                END;
                $$ LANGUAGE plpgsql;
                """.formatted(FN, walletId, SEQ));
        db.owner().execute(
                "CREATE TRIGGER " + TRG + " BEFORE INSERT ON wallet_activity FOR EACH ROW EXECUTE FUNCTION " + FN + "()");
    }

    private static void dropFault(Db db) {
        try {
            db.owner().execute("DROP TRIGGER IF EXISTS " + TRG + " ON wallet_activity");
        } catch (Exception ignored) {
            // best-effort cleanup
        }
        try {
            db.owner().execute("DROP FUNCTION IF EXISTS " + FN + "()");
        } catch (Exception ignored) {
            // best-effort cleanup
        }
        try {
            db.owner().execute("DROP SEQUENCE IF EXISTS " + SEQ);
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static void runRelayUntilSent(DrillEnv env, String businessId) {
        OutboxRelay relay = env.bean(OutboxRelay.class);
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            env.clock.advance(Duration.ofSeconds(2));
            relay.runOnce();
            long sent = env.db.count(
                    "SELECT COUNT(*) FROM outbox_event WHERE business_id = ? AND event_type = 'TOPUP_SUCCEEDED' AND status = 'SENT'",
                    businessId);
            if (sent == 1) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("outbox event for " + businessId + " not SENT within timeout");
    }

    private static void awaitSequenceAtLeast(Db db, long min, Duration timeout) {
        awaitTrue("fault sequence >= " + min, timeout, () -> sequenceValue(db) >= min);
    }

    private static long sequenceValue(Db db) {
        Map<String, Object> row = db.owner().queryForMap("SELECT last_value, is_called FROM " + SEQ);
        long last = ((Number) row.get("last_value")).longValue();
        boolean called = Boolean.TRUE.equals(row.get("is_called"));
        return called ? last : 0L;
    }

    private static RecordPos findRecord(String topic, String eventId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, DrillConfig.KAFKA_BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "readonly-dbfault-" + UUID.randomUUID());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.value() != null && record.value().contains(eventId)) {
                        return new RecordPos(record.partition(), record.offset());
                    }
                }
            }
        }
        throw new AssertionError("Kafka record for event_id " + eventId + " not found on topic " + topic);
    }

    private static Long committedOffset(String groupId, String topic, int partition) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, DrillConfig.KAFKA_BOOTSTRAP);
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS);
            OffsetAndMetadata meta = committed.get(new TopicPartition(topic, partition));
            return meta == null ? null : meta.offset();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read committed offset for " + groupId, e);
        }
    }

    private static void awaitTrue(String what, Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("Timed out waiting for: " + what);
    }

    @FunctionalInterface
    private interface BooleanSupplier {
        boolean getAsBoolean();
    }

    private record RecordPos(int partition, long offset) {}

    private static BackOff readBackOff(DefaultErrorHandler handler) {
        Object tracker = invoke(handler, "getFailureTracker");
        Object backOff = field(tracker, "backOff");
        if (backOff instanceof BackOff bo) {
            return bo;
        }
        throw new IllegalStateException("Unable to read BackOff from FailedRecordTracker");
    }

    private static Map<?, ?> readClassifications(DefaultErrorHandler handler) {
        Object classifier = invoke(handler, "getClassifier");
        Object classified = invoke(classifier, "getClassified");
        if (classified instanceof Map<?, ?> map) {
            return map;
        }
        throw new IllegalStateException("Unable to read classified map from exception classifier");
    }

    private static boolean readDefaultRetryable(DefaultErrorHandler handler) {
        Object classifier = invoke(handler, "getClassifier");
        Object classified = invoke(classifier, "classify", new Class<?>[] {Throwable.class}, new RuntimeException("probe"));
        if (classified instanceof Boolean b) {
            return b;
        }
        Object defaultValue = fieldUp(classifier, "defaultValue");
        if (defaultValue instanceof Boolean b) {
            return b;
        }
        throw new IllegalStateException("Unable to read default retryable flag");
    }

    @SuppressWarnings("unchecked")
    private static BiConsumer<ConsumerRecord<?, ?>, Exception> readRecoverer(DefaultErrorHandler handler) {
        Object tracker = invoke(handler, "getFailureTracker");
        Object recoverer = field(tracker, "recoverer");
        if (recoverer instanceof BiConsumer<?, ?> consumer) {
            return (BiConsumer<ConsumerRecord<?, ?>, Exception>) consumer;
        }
        throw new IllegalStateException("Unable to read recoverer from FailedRecordTracker");
    }

    private static Object invoke(Object target, String method) {
        return invoke(target, method, new Class<?>[] {}, new Object[] {});
    }

    private static Object invoke(Object target, String method, Class<?>[] types, Object... args) {
        Method m = findMethod(target.getClass(), method, types);
        if (m == null) {
            throw new IllegalStateException("Method not found: " + method + " on " + target.getClass().getName());
        }
        m.setAccessible(true);
        try {
            return m.invoke(target, args);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Invoke failed: " + method, e);
        }
    }

    private static Object field(Object target, String name) {
        Field f = findField(target.getClass(), name);
        if (f == null) {
            throw new IllegalStateException("Field not found: " + name + " on " + target.getClass().getName());
        }
        f.setAccessible(true);
        try {
            return f.get(target);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object fieldUp(Object target, String name) {
        Field f = findField(target.getClass(), name);
        if (f == null) {
            return null;
        }
        f.setAccessible(true);
        try {
            return f.get(target);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Field findField(Class<?> type, String name) {
        Class<?> c = type;
        while (c != null && c != Object.class) {
            try {
                return c.getDeclaredField(name);
            } catch (NoSuchFieldException e) {
                c = c.getSuperclass();
            }
        }
        return null;
    }

    private static Method findMethod(Class<?> type, String name, Class<?>... params) {
        Class<?> c = type;
        while (c != null && c != Object.class) {
            try {
                return c.getDeclaredMethod(name, params);
            } catch (NoSuchMethodException e) {
                c = c.getSuperclass();
            }
        }
        return null;
    }
}
