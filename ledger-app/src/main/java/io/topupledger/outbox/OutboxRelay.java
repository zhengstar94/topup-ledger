package io.topupledger.outbox;

import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.common.LedgerProperties;
import io.topupledger.common.Times;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Delivers outbox events to Kafka, at least once.
 *
 * <p>Claiming is one short transaction (SELECT ... FOR UPDATE SKIP LOCKED, write a fresh claim
 * token and expiry, commit). Kafka is only called after that commit, so no database lock is held
 * while waiting for the network. Every write-back is conditional on (id, claim token): a worker
 * whose claim expired and was taken over updates zero rows and drops its result.
 *
 * <p>Healthy {@code SENT} write-backs may be flushed in bounded segments
 * ({@code ledger.outbox.sent-writeback-batch-size}); failure paths and the last automatic attempt
 * still write back immediately.
 */
@Service
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    public enum Result { SENT, CLAIM_LOST, RETRY_SCHEDULED, NEEDS_MANUAL_REPLAY }

    public record Outcome(UUID eventId, UUID claimToken, int attempt, Result result, String detail) {}

    /**
     * One claim-and-deliver pass. {@code claimedCount} is the number of rows claimed before deliver
     * (including any that later become CLAIM_LOST / RETRY / NEEDS_MANUAL_REPLAY).
     */
    public record BatchDelivery(List<Outcome> outcomes, int claimedCount) {
        public boolean empty() {
            return claimedCount == 0;
        }

        /** True when this pass filled the configured batch size (more backlog may remain). */
        public boolean fullBatch(int batchSize) {
            return claimedCount >= batchSize;
        }
    }

    private record Claimed(long id, UUID eventId, String eventType, String businessId, long walletId,
                           String payload, Instant createdAt, int attempt, UUID claimToken) {}

    /** One ACK'd success waiting for a bounded SENT segment flush. */
    private record PendingSent(Claimed event, Instant sentAt) {}

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final Clock clock;
    private final FaultInjector faults;
    private final LedgerProperties.Outbox config;
    private final String topic;
    private final TransactionTemplate tx;

    public OutboxRelay(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka, Clock clock, FaultInjector faults,
                       LedgerProperties properties, PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.clock = clock;
        this.faults = faults;
        this.config = properties.outbox();
        this.topic = properties.kafka().topic();
        this.tx = new TransactionTemplate(txManager);
        if (config.sentWritebackBatchSize() < 1 || config.sentWritebackBatchSize() > config.batchSize()) {
            throw new IllegalArgumentException(
                    "ledger.outbox.sent-writeback-batch-size must be >= 1 and <= batch-size, got "
                            + config.sentWritebackBatchSize() + " (batch-size=" + config.batchSize() + ")");
        }
    }

    /** Configured claim batch size; used by the scheduler to detect a full batch. */
    public int batchSize() {
        return config.batchSize();
    }

    /** Claims one batch and tries to deliver it. Safe to run from any number of workers at once. */
    public List<Outcome> runOnce() {
        return deliverBatch().outcomes();
    }

    /**
     * Same as {@link #runOnce()}, but also exposes how many rows were claimed so a caller can decide
     * whether the backlog is drained or a full batch remains.
     */
    public BatchDelivery deliverBatch() {
        List<Claimed> batch = claim();
        faults.hit(FaultPoints.OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH);
        List<Outcome> outcomes = new ArrayList<>(batch.size());
        // Local to this call only — never an instance field (concurrent workers must not share it).
        List<PendingSent> successBuffer = new ArrayList<>();
        for (Claimed event : batch) {
            boolean lastAttempt = event.attempt() >= config.maxAttempts();
            boolean immediate = lastAttempt || config.sentWritebackBatchSize() <= 1;
            if (immediate && !successBuffer.isEmpty()) {
                outcomes.addAll(flushSentSegment(successBuffer));
                successBuffer.clear();
            }
            try {
                publish(event);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                flushSuccessBufferPreservingInterrupt(successBuffer, outcomes);
                outcomes.add(failed(event, e));
                continue;
            } catch (Exception e) {
                if (!successBuffer.isEmpty()) {
                    outcomes.addAll(flushSentSegment(successBuffer));
                    successBuffer.clear();
                }
                outcomes.add(failed(event, e));
                continue;
            }
            // Fault point stays outside the send-exception catch. SimulatedCrash / DB errors must not
            // be classified as Kafka send failures, and nothing here runs in a finally that would
            // force-write the crashed event.
            faults.hit(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
            Instant sentAt = clock.instant();
            if (immediate) {
                outcomes.add(markSentImmediate(event, sentAt));
            } else {
                successBuffer.add(new PendingSent(event, sentAt));
                if (successBuffer.size() >= config.sentWritebackBatchSize()) {
                    outcomes.addAll(flushSentSegment(successBuffer));
                    successBuffer.clear();
                }
            }
        }
        if (!successBuffer.isEmpty()) {
            outcomes.addAll(flushSentSegment(successBuffer));
            successBuffer.clear();
        }
        return new BatchDelivery(List.copyOf(outcomes), batch.size());
    }

    private List<Claimed> claim() {
        return tx.execute(st -> {
            Instant now = clock.instant();
            List<Long> ids = jdbc.queryForList(
                    """
                    SELECT id FROM outbox_event
                     WHERE (status = 'PENDING' AND next_attempt_at <= ?)
                        OR (status = 'CLAIMED' AND claim_expires_at <= ?)
                     ORDER BY id
                     LIMIT ?
                       FOR UPDATE SKIP LOCKED
                    """,
                    Long.class, Times.odt(now), Times.odt(now), config.batchSize());
            if (ids.isEmpty()) {
                return List.of();
            }

            // Park exhausted rows among this claim's locked candidates only (never refill after park).
            List<Long> parkedIds = jdbc.query(con -> {
                PreparedStatement ps = con.prepareStatement(
                        """
                        UPDATE outbox_event
                           SET status = 'NEEDS_MANUAL_REPLAY', claim_token = NULL, claim_expires_at = NULL,
                               last_error = 'claim expired after the last automatic attempt'
                         WHERE id = ANY (?) AND attempts >= ?
                        RETURNING id
                        """);
                ps.setArray(1, con.createArrayOf("int8", ids.toArray(Long[]::new)));
                ps.setInt(2, config.maxAttempts());
                return ps;
            }, (rs, i) -> rs.getLong("id"));
            for (Long parkedId : parkedIds) {
                log.warn("Outbox event id={} moved to NEEDS_MANUAL_REPLAY (claim expired, attempts used up)",
                        parkedId);
            }

            Set<Long> parked = new HashSet<>(parkedIds);
            List<Long> remaining = new ArrayList<>(ids.size() - parked.size());
            for (Long id : ids) {
                if (!parked.contains(id)) {
                    remaining.add(id);
                }
            }
            if (remaining.isEmpty()) {
                return List.of();
            }

            Long[] remainingIds = remaining.toArray(Long[]::new);
            UUID[] tokens = new UUID[remainingIds.length];
            for (int i = 0; i < tokens.length; i++) {
                tokens[i] = UUID.randomUUID();
            }

            List<Claimed> returned = jdbc.query(con -> {
                PreparedStatement ps = con.prepareStatement(
                        """
                        UPDATE outbox_event o
                           SET status = 'CLAIMED', claim_token = u.token, claim_expires_at = ?,
                               attempts = o.attempts + 1, last_claimed_at = ?
                          FROM UNNEST(?::bigint[], ?::uuid[]) AS u(id, token)
                         WHERE o.id = u.id
                        RETURNING o.id, o.event_id, o.event_type, o.business_id, o.wallet_id, o.payload,
                                  o.created_at, o.attempts, o.claim_token
                        """);
                ps.setObject(1, Times.odt(now.plus(config.claimTtl())));
                ps.setObject(2, Times.odt(now));
                ps.setArray(3, con.createArrayOf("int8", remainingIds));
                ps.setArray(4, con.createArrayOf("uuid", tokens));
                return ps;
            }, (rs, i) -> {
                Long id = rs.getObject("id", Long.class);
                if (id == null) {
                    throw new IllegalStateException("claim RETURNING produced a null id");
                }
                UUID token = rs.getObject("claim_token", UUID.class);
                if (token == null) {
                    throw new IllegalStateException("claim RETURNING produced a null claim_token for id=" + id);
                }
                return new Claimed(id, rs.getObject("event_id", UUID.class), rs.getString("event_type"),
                        rs.getString("business_id"), rs.getLong("wallet_id"), rs.getString("payload"),
                        Times.instant(rs, "created_at"), rs.getInt("attempts"), token);
            });

            if (returned.size() != remaining.size()) {
                throw new IllegalStateException("claim RETURNING size mismatch: expected " + remaining.size()
                        + " got " + returned.size());
            }
            Map<Long, Claimed> byId = HashMap.newHashMap(returned.size());
            for (Claimed row : returned) {
                if (byId.put(row.id(), row) != null) {
                    throw new IllegalStateException("claim RETURNING duplicated id=" + row.id());
                }
            }
            if (byId.size() != remaining.size()) {
                throw new IllegalStateException("claim RETURNING unique-id count mismatch: expected "
                        + remaining.size() + " got " + byId.size());
            }
            for (Long id : remaining) {
                if (!byId.containsKey(id)) {
                    throw new IllegalStateException("claim RETURNING missing id=" + id);
                }
            }

            // Assemble in the original candidate ORDER BY id (remaining preserves that order).
            List<Claimed> claimed = new ArrayList<>(remaining.size());
            for (Long id : remaining) {
                claimed.add(byId.get(id));
            }
            return claimed;
        });
    }

    /**
     * Single-event path kept for reflection callers (Phase 2A item 8) and as the immediate
     * write-back core shared with the batch path when the segment size is 1 or the event is on its
     * last automatic attempt.
     */
    private Outcome deliver(Claimed event) {
        try {
            publish(event);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return failed(event, e);
        } catch (Exception e) {
            return failed(event, e);
        }
        faults.hit(FaultPoints.OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT);
        return markSentImmediate(event, clock.instant());
    }

    private void publish(Claimed event) throws Exception {
        // The partition key is the wallet ID. It spreads load; it is not an ordering guarantee.
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, String.valueOf(event.walletId()),
                OutboxEnvelope.build(event.eventId(), event.id(), event.eventType(), event.businessId(),
                        event.walletId(), event.createdAt(), event.payload()));
        record.headers().add(OutboxEnvelope.HEADER_EVENT_ID, bytes(event.eventId().toString()));
        record.headers().add(OutboxEnvelope.HEADER_EVENT_TYPE, bytes(event.eventType()));
        record.headers().add(OutboxEnvelope.HEADER_BUSINESS_ID, bytes(event.businessId()));
        kafka.send(record).get(config.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
    }

    private Outcome markSentImmediate(Claimed event, Instant sentAt) {
        int updated = jdbc.update(
                """
                UPDATE outbox_event
                   SET status = 'SENT', sent_at = ?, claim_token = NULL, claim_expires_at = NULL, last_error = NULL
                 WHERE id = ? AND claim_token = ? AND status = 'CLAIMED'
                """,
                Times.odt(sentAt), event.id(), event.claimToken());
        if (updated == 0) {
            log.warn("Outbox event {} was sent, but this worker's claim {} is no longer current; SENT write-back "
                    + "dropped", event.eventId(), event.claimToken());
            return new Outcome(event.eventId(), event.claimToken(), event.attempt(), Result.CLAIM_LOST,
                    "SENT write-back affected 0 rows");
        }
        return new Outcome(event.eventId(), event.claimToken(), event.attempt(), Result.SENT, null);
    }

    /**
     * Flushes one SENT segment in an independent short transaction. RETURNING id set validation
     * (no duplicates, subset of input; order-independent) finishes before commit.
     */
    private List<Outcome> flushSentSegment(List<PendingSent> segment) {
        if (segment.isEmpty()) {
            return List.of();
        }
        List<PendingSent> snapshot = List.copyOf(segment);
        return tx.execute(status -> {
            Long[] ids = new Long[snapshot.size()];
            UUID[] tokens = new UUID[snapshot.size()];
            Object[] sentAts = new Object[snapshot.size()];
            Set<Long> inputIds = HashSet.newHashSet(snapshot.size());
            for (int i = 0; i < snapshot.size(); i++) {
                PendingSent pending = snapshot.get(i);
                ids[i] = pending.event().id();
                tokens[i] = pending.event().claimToken();
                sentAts[i] = Times.odt(pending.sentAt());
                inputIds.add(pending.event().id());
            }
            List<Long> returnedIds = jdbc.query(con -> {
                PreparedStatement ps = con.prepareStatement(
                        """
                        UPDATE outbox_event o
                           SET status = 'SENT', sent_at = u.sent_at, claim_token = NULL,
                               claim_expires_at = NULL, last_error = NULL
                          FROM UNNEST(?::bigint[], ?::uuid[], ?::timestamptz[]) AS u(id, token, sent_at)
                         WHERE o.id = u.id AND o.claim_token = u.token AND o.status = 'CLAIMED'
                        RETURNING o.id
                        """);
                ps.setArray(1, con.createArrayOf("int8", ids));
                ps.setArray(2, con.createArrayOf("uuid", tokens));
                ps.setArray(3, con.createArrayOf("timestamptz", sentAts));
                return ps;
            }, (rs, i) -> {
                Long id = rs.getObject("id", Long.class);
                if (id == null) {
                    throw new IllegalStateException("SENT segment RETURNING produced a null id");
                }
                return id;
            });

            Set<Long> returned = HashSet.newHashSet(returnedIds.size());
            for (Long id : returnedIds) {
                if (!returned.add(id)) {
                    throw new IllegalStateException("SENT segment RETURNING duplicated id=" + id);
                }
                if (!inputIds.contains(id)) {
                    throw new IllegalStateException("SENT segment RETURNING unexpected id=" + id);
                }
            }

            List<Outcome> outcomes = new ArrayList<>(snapshot.size());
            for (PendingSent pending : snapshot) {
                Claimed event = pending.event();
                if (returned.contains(event.id())) {
                    outcomes.add(new Outcome(event.eventId(), event.claimToken(), event.attempt(), Result.SENT,
                            null));
                } else {
                    log.warn("Outbox event {} was sent, but this worker's claim {} is no longer current; SENT "
                                    + "write-back dropped",
                            event.eventId(), event.claimToken());
                    outcomes.add(new Outcome(event.eventId(), event.claimToken(), event.attempt(),
                            Result.CLAIM_LOST, "SENT write-back affected 0 rows"));
                }
            }
            return outcomes;
        });
    }

    private void flushSuccessBufferPreservingInterrupt(List<PendingSent> successBuffer, List<Outcome> outcomes) {
        if (successBuffer.isEmpty()) {
            return;
        }
        boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            outcomes.addAll(flushSentSegment(successBuffer));
            successBuffer.clear();
        } catch (RuntimeException e) {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }
    }

    private Outcome failed(Claimed event, Exception error) {
        String message = error.getClass().getSimpleName() + ": " + error.getMessage();
        if (message.length() > 500) {
            message = message.substring(0, 500);
        }
        boolean exhausted = event.attempt() >= config.maxAttempts();
        Duration backoff = config.backoffBase().multipliedBy(1L << Math.min(event.attempt() - 1, 20));
        int updated = jdbc.update(
                """
                UPDATE outbox_event
                   SET status = ?, claim_token = NULL, claim_expires_at = NULL, last_error = ?, next_attempt_at = ?
                 WHERE id = ? AND claim_token = ? AND status = 'CLAIMED'
                """,
                exhausted ? "NEEDS_MANUAL_REPLAY" : "PENDING", message, Times.odt(clock.instant().plus(backoff)),
                event.id(), event.claimToken());
        if (updated == 0) {
            log.warn("Outbox event {} failed, but this worker's claim is no longer current; failure write-back "
                    + "dropped", event.eventId());
            return new Outcome(event.eventId(), event.claimToken(), event.attempt(), Result.CLAIM_LOST,
                    "failure write-back affected 0 rows");
        }
        log.warn("Outbox event {} attempt {} failed: {}", event.eventId(), event.attempt(), message);
        return new Outcome(event.eventId(), event.claimToken(), event.attempt(),
                exhausted ? Result.NEEDS_MANUAL_REPLAY : Result.RETRY_SCHEDULED, message);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
