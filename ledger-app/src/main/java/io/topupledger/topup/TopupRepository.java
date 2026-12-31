package io.topupledger.topup;

import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class TopupRepository {

    static final RowMapper<TopupOrder> MAPPER = (rs, i) -> new TopupOrder(
            rs.getLong("id"), rs.getString("client_id"), rs.getLong("wallet_id"), rs.getString("channel"),
            rs.getString("merchant_reference"), rs.getLong("amount"), rs.getString("currency"),
            TopupStatus.valueOf(rs.getString("status")), rs.getString("channel_txn_id"),
            Times.instant(rs, "channel_completed_at"), Times.instant(rs, "confirmation_received_at"),
            rs.getBoolean("needs_inquiry"), rs.getString("last_submit_result"),
            Times.instant(rs, "last_inquiry_at"), rs.getString("last_inquiry_result"),
            rs.getInt("resend_count"), rs.getBoolean("needs_manual_handling"), Times.instant(rs, "created_at"));

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public TopupRepository(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    public TopupOrder insertPending(String clientId, String idempotencyKey, long walletId, String channel,
                                    String merchantReference, long amount, String currency) {
        Instant now = clock.instant();
        Long id = jdbc.queryForObject(
                """
                INSERT INTO topup_order (client_id, idempotency_key, wallet_id, channel, merchant_reference, amount,
                                         currency, status, needs_inquiry, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', TRUE, ?, ?) RETURNING id
                """,
                Long.class, clientId, idempotencyKey, walletId, channel, merchantReference, amount, currency,
                Times.odt(now), Times.odt(now));
        return find(id).orElseThrow();
    }

    public Optional<TopupOrder> find(long id) {
        return jdbc.query("SELECT * FROM topup_order WHERE id = ?", MAPPER, id).stream().findFirst();
    }

    public Optional<TopupOrder> findByReference(String channel, String merchantReference) {
        return jdbc.query("SELECT * FROM topup_order WHERE channel = ? AND merchant_reference = ?", MAPPER,
                channel, merchantReference).stream().findFirst();
    }

    public Optional<TopupOrder> lockByReference(String channel, String merchantReference) {
        return jdbc.query("SELECT * FROM topup_order WHERE channel = ? AND merchant_reference = ? FOR UPDATE",
                MAPPER, channel, merchantReference).stream().findFirst();
    }

    public Optional<TopupOrder> lock(long id) {
        return jdbc.query("SELECT * FROM topup_order WHERE id = ? FOR UPDATE", MAPPER, id).stream().findFirst();
    }

    public void markSucceeded(long id, String channelTxnId, Instant channelCompletedAt) {
        Instant now = clock.instant();
        jdbc.update(
                """
                UPDATE topup_order
                   SET status = 'SUCCEEDED', channel_txn_id = COALESCE(channel_txn_id, ?), channel_completed_at = ?,
                       confirmation_received_at = ?, needs_inquiry = FALSE, updated_at = ?
                 WHERE id = ? AND status = 'PENDING'
                """,
                channelTxnId, Times.odt(channelCompletedAt), Times.odt(now), Times.odt(now), id);
    }

    public void markFailed(long id, String channelTxnId, Instant channelCompletedAt) {
        Instant now = clock.instant();
        jdbc.update(
                """
                UPDATE topup_order
                   SET status = 'FAILED', channel_txn_id = COALESCE(channel_txn_id, ?), channel_completed_at = ?,
                       confirmation_received_at = ?, needs_inquiry = FALSE, updated_at = ?
                 WHERE id = ? AND status = 'PENDING'
                """,
                channelTxnId, Times.odt(channelCompletedAt), Times.odt(now), Times.odt(now), id);
    }

    /** Records the outcome of a submit (initial or controlled resend). Only touches PENDING orders. */
    public void recordSubmit(long id, String result, boolean accepted, String channelTxnId) {
        jdbc.update(
                """
                UPDATE topup_order
                   SET last_submit_result = ?, needs_inquiry = ?, channel_txn_id = COALESCE(channel_txn_id, ?),
                       updated_at = ?
                 WHERE id = ? AND status = 'PENDING'
                """,
                result, !accepted, channelTxnId, Times.odt(clock.instant()), id);
    }

    public void recordInquiry(long id, String result, Boolean needsInquiry, String channelTxnId) {
        Instant now = clock.instant();
        jdbc.update(
                """
                UPDATE topup_order
                   SET last_inquiry_at = ?, last_inquiry_result = ?,
                       needs_inquiry = CASE WHEN status = 'PENDING' THEN COALESCE(?, needs_inquiry) ELSE needs_inquiry END,
                       channel_txn_id = COALESCE(channel_txn_id, ?), updated_at = ?
                 WHERE id = ?
                """,
                Times.odt(now), result, needsInquiry, channelTxnId, Times.odt(now), id);
    }

    /** Atomically consumes one resend. The counter lives in the database, so a restart does not reset it. */
    public boolean consumeResend(long id, int maxResends) {
        return jdbc.update(
                "UPDATE topup_order SET resend_count = resend_count + 1, updated_at = ? "
                        + "WHERE id = ? AND status = 'PENDING' AND resend_count < ?",
                Times.odt(clock.instant()), id, maxResends) == 1;
    }

    public void markNeedsManualHandling(long id) {
        jdbc.update("UPDATE topup_order SET needs_manual_handling = TRUE, updated_at = ? "
                + "WHERE id = ? AND status = 'PENDING'", Times.odt(clock.instant()), id);
    }

    /**
     * PENDING orders due for an inquiry: not yet acknowledged by the channel (needs_inquiry) after
     * the short interval, acknowledged-but-unconfirmed ones after the longer one.
     */
    public List<TopupOrder> findDueForInquiry(Duration unackedInterval, Duration ackedInterval, int limit) {
        Instant now = clock.instant();
        return jdbc.query(
                """
                SELECT * FROM topup_order
                 WHERE status = 'PENDING' AND NOT needs_manual_handling
                   AND ((needs_inquiry AND COALESCE(last_inquiry_at, created_at) <= ?)
                     OR (NOT needs_inquiry AND COALESCE(last_inquiry_at, created_at) <= ?))
                 ORDER BY id LIMIT ?
                """,
                MAPPER, Times.odt(now.minus(unackedInterval)), Times.odt(now.minus(ackedInterval)), limit);
    }
}
