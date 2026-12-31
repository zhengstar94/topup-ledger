package io.topupledger.idempotency;

import io.topupledger.common.ApiException;
import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.common.Json;
import io.topupledger.common.LedgerProperties;
import io.topupledger.common.Times;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Idempotency keyed by (client_id, idempotency_key), backed by a unique constraint.
 *
 * <ol>
 *   <li>The key is claimed in its own short transaction (status PROCESSING + lease), so a concurrent
 *       request with the same key sees it immediately and gets "in progress" instead of waiting.</li>
 *   <li>The business transaction marks the record COMPLETED and stores the response in the same
 *       database transaction as the business change.</li>
 *   <li>If the owner dies, the lease expires and the next request with the same key takes over.</li>
 * </ol>
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);

    public record StoredResponse(int status, String body, boolean replayed) {}

    /** Handed to the business action so it can complete the record inside its own transaction. */
    public final class Context {
        private final long recordId;
        private final UUID leaseToken;
        private StoredResponse completed;

        private Context(long recordId, UUID leaseToken) {
            this.recordId = recordId;
            this.leaseToken = leaseToken;
        }

        /** Must be called inside the business transaction. */
        public void complete(int status, Object body) {
            String json = body instanceof String s ? s : IdempotencyService.this.json.write(body);
            int updated = jdbc.update(
                    """
                    UPDATE idempotency_record
                       SET status = 'COMPLETED', response_status = ?, response_body = ?, completed_at = ?
                     WHERE id = ? AND lease_token = ? AND status = 'PROCESSING'
                    """,
                    status, json, Times.odt(clock.instant()), recordId, leaseToken);
            if (updated != 1) {
                throw ApiException.conflict(
                        "REQUEST_IN_PROGRESS", "Idempotency lease was taken over by another request");
            }
            completed = new StoredResponse(status, json, false);
        }

        public StoredResponse response() {
            return completed;
        }
    }

    private record Existing(long id, String operation, String requestHash, String status,
                            Integer responseStatus, String responseBody) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate newTx;
    private final Clock clock;
    private final Json json;
    private final FaultInjector faults;
    private final LedgerProperties properties;

    public IdempotencyService(JdbcTemplate jdbc, PlatformTransactionManager txManager, Clock clock, Json json,
                              FaultInjector faults, LedgerProperties properties) {
        this.jdbc = jdbc;
        this.newTx = new TransactionTemplate(txManager);
        this.newTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.clock = clock;
        this.json = json;
        this.faults = faults;
        this.properties = properties;
    }

    /**
     * Runs {@code action} at most once per (clientId, key). The action must call
     * {@link Context#complete} inside its business transaction; a rejected action (ApiException)
     * is stored as the final answer for the key as well.
     */
    public StoredResponse execute(String clientId, String key, String operation, String requestFingerprint,
                                  Function<Context, StoredResponse> action) {
        String hash = sha256(operation + "\n" + requestFingerprint);
        UUID token = UUID.randomUUID();
        Instant now = clock.instant();
        Instant leaseUntil = now.plus(properties.idempotency().lease());

        Long recordId = newTx.execute(st -> {
            List<Long> ids = jdbc.queryForList(
                    """
                    INSERT INTO idempotency_record
                        (client_id, idempotency_key, operation, request_hash, status, lease_token, lease_expires_at, created_at)
                    VALUES (?, ?, ?, ?, 'PROCESSING', ?, ?, ?)
                    ON CONFLICT (client_id, idempotency_key) DO NOTHING
                    RETURNING id
                    """,
                    Long.class, clientId, key, operation, hash, token, Times.odt(leaseUntil), Times.odt(now));
            return ids.isEmpty() ? null : ids.get(0);
        });

        if (recordId == null) {
            Existing existing = jdbc.queryForObject(
                    """
                    SELECT id, operation, request_hash, status, response_status, response_body
                      FROM idempotency_record WHERE client_id = ? AND idempotency_key = ?
                    """,
                    (rs, i) -> new Existing(rs.getLong("id"), rs.getString("operation"), rs.getString("request_hash"),
                            rs.getString("status"), (Integer) rs.getObject("response_status"),
                            rs.getString("response_body")),
                    clientId, key);
            if (!existing.requestHash().equals(hash)) {
                throw ApiException.unprocessable("IDEMPOTENCY_KEY_REUSED",
                        "This Idempotency-Key was already used with a different request");
            }
            if ("COMPLETED".equals(existing.status())) {
                return new StoredResponse(existing.responseStatus(), existing.responseBody(), true);
            }
            // PROCESSING: take over only if the previous owner's lease has expired.
            int tookOver = jdbc.update(
                    """
                    UPDATE idempotency_record SET lease_token = ?, lease_expires_at = ?
                     WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at <= ?
                    """,
                    token, Times.odt(leaseUntil), existing.id(), Times.odt(now));
            if (tookOver != 1) {
                throw ApiException.conflict("REQUEST_IN_PROGRESS",
                        "A request with this Idempotency-Key is still being processed");
            }
            log.info("Took over expired idempotency lease for client={} key={}", clientId, key);
            recordId = existing.id();
        }

        Context ctx = new Context(recordId, token);
        faults.hit(FaultPoints.IDEMPOTENCY_AFTER_CLAIM);
        try {
            StoredResponse response = action.apply(ctx);
            if (ctx.completed == null) {
                throw new IllegalStateException("Idempotent action did not complete its record");
            }
            return response;
        } catch (ApiException rejection) {
            if (ctx.completed == null) {
                // A deterministic business rejection is the final answer for this key.
                newTx.executeWithoutResult(st -> ctx.complete(rejection.status().value(),
                        new io.topupledger.common.ErrorBody(rejection.code(), rejection.getMessage())));
            }
            throw rejection;
        } catch (RuntimeException failure) {
            if (ctx.completed == null) {
                // Unexpected failure: nothing was committed, so let the caller retry right away.
                jdbc.update("UPDATE idempotency_record SET lease_expires_at = ? "
                        + "WHERE id = ? AND lease_token = ? AND status = 'PROCESSING'",
                        Times.odt(clock.instant()), recordId, token);
            }
            throw failure;
        }
    }

    public static HttpStatus statusOf(StoredResponse response) {
        return HttpStatus.valueOf(response.status());
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
