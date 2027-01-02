package io.topupledger.topup;

import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Component;

/** Persistence for top-up manual-resolution proposals and append-only history. */
@Component
public class ManualResolutionStore {

    public record Proposal(
            long id,
            long topupId,
            String status,
            long version,
            String makerId,
            String checkerId,
            String targetStatus,
            String evidenceChannel,
            String evidenceMerchantReference,
            String evidenceCurrency,
            long evidenceAmount,
            String evidenceChannelStatus,
            String evidenceChannelTxnId,
            Instant evidenceCompletedAt,
            String evidenceCompletedAtRaw,
            Instant evidenceCollectedAt,
            String evidenceRef,
            String reason,
            String rejectReason,
            Instant approvedAt,
            Instant rejectedAt,
            Instant supersededAt,
            Instant createdAt,
            Instant updatedAt,
            String executedDbRole) {}

    public record History(
            long id,
            long resolutionId,
            long topupId,
            String action,
            String oldStatus,
            String newStatus,
            String actorType,
            String actorId,
            long resolutionVersion,
            String targetStatus,
            String evidenceChannelStatus,
            Long evidenceAmount,
            String evidenceChannelTxnId,
            Instant evidenceCompletedAt,
            String evidenceRef,
            String reason,
            String result,
            String executedDbRole,
            Instant occurredAt) {}

    private static final RowMapper<Proposal> PROPOSAL = (rs, i) -> new Proposal(
            rs.getLong("id"),
            rs.getLong("topup_id"),
            rs.getString("status"),
            rs.getLong("version"),
            rs.getString("maker_id"),
            rs.getString("checker_id"),
            rs.getString("target_status"),
            rs.getString("evidence_channel"),
            rs.getString("evidence_merchant_reference"),
            rs.getString("evidence_currency"),
            rs.getLong("evidence_amount"),
            rs.getString("evidence_channel_status"),
            rs.getString("evidence_channel_txn_id"),
            rs.getObject("evidence_completed_at", OffsetDateTime.class).toInstant(),
            rs.getString("evidence_completed_at_raw"),
            rs.getObject("evidence_collected_at", OffsetDateTime.class).toInstant(),
            rs.getString("evidence_ref"),
            rs.getString("reason"),
            rs.getString("reject_reason"),
            odt(rs.getObject("approved_at", OffsetDateTime.class)),
            odt(rs.getObject("rejected_at", OffsetDateTime.class)),
            odt(rs.getObject("superseded_at", OffsetDateTime.class)),
            rs.getObject("created_at", OffsetDateTime.class).toInstant(),
            rs.getObject("updated_at", OffsetDateTime.class).toInstant(),
            rs.getString("executed_db_role"));

    private static final RowMapper<History> HISTORY = (rs, i) -> new History(
            rs.getLong("id"),
            rs.getLong("resolution_id"),
            rs.getLong("topup_id"),
            rs.getString("action"),
            rs.getString("old_status"),
            rs.getString("new_status"),
            rs.getString("actor_type"),
            rs.getString("actor_id"),
            rs.getLong("resolution_version"),
            rs.getString("target_status"),
            rs.getString("evidence_channel_status"),
            (Long) rs.getObject("evidence_amount"),
            rs.getString("evidence_channel_txn_id"),
            odt(rs.getObject("evidence_completed_at", OffsetDateTime.class)),
            rs.getString("evidence_ref"),
            rs.getString("reason"),
            rs.getString("result"),
            rs.getString("executed_db_role"),
            rs.getObject("occurred_at", OffsetDateTime.class).toInstant());

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public ManualResolutionStore(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    public Optional<Proposal> lockPendingByTopupId(long topupId) {
        return jdbc.query(
                "SELECT * FROM topup_manual_resolution WHERE topup_id = ? AND status = 'PENDING_APPROVAL' FOR UPDATE",
                PROPOSAL, topupId).stream().findFirst();
    }

    public Optional<Proposal> lockById(long id) {
        return jdbc.query("SELECT * FROM topup_manual_resolution WHERE id = ? FOR UPDATE", PROPOSAL, id)
                .stream().findFirst();
    }

    public Optional<Proposal> findById(long id) {
        return jdbc.query("SELECT * FROM topup_manual_resolution WHERE id = ?", PROPOSAL, id).stream().findFirst();
    }

    public List<Proposal> listForTopup(long topupId) {
        return jdbc.query(
                "SELECT * FROM topup_manual_resolution WHERE topup_id = ? ORDER BY id",
                PROPOSAL, topupId);
    }

    public List<History> historyForTopup(long topupId) {
        return jdbc.query(
                "SELECT * FROM topup_manual_resolution_history WHERE topup_id = ? ORDER BY id",
                HISTORY, topupId);
    }

    public Optional<Proposal> latestForTopup(long topupId) {
        return jdbc.query(
                "SELECT * FROM topup_manual_resolution WHERE topup_id = ? ORDER BY id DESC LIMIT 1",
                PROPOSAL, topupId).stream().findFirst();
    }

    public long insertProposed(long topupId, String makerId, String targetStatus, EvidenceSnapshot evidence,
                               String evidenceRef, String reason) {
        Instant now = clock.instant();
        Long id = jdbc.queryForObject(
                """
                INSERT INTO topup_manual_resolution (
                    topup_id, status, version, maker_id, target_status,
                    evidence_channel, evidence_merchant_reference, evidence_currency, evidence_amount,
                    evidence_channel_status, evidence_channel_txn_id, evidence_completed_at, evidence_completed_at_raw,
                    evidence_collected_at, evidence_ref, reason, created_at, updated_at, executed_db_role)
                VALUES (?, 'PENDING_APPROVAL', 1, ?, ?,
                        ?, ?, ?, ?,
                        ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, current_user)
                RETURNING id
                """,
                Long.class,
                topupId, makerId, targetStatus,
                evidence.channel(), evidence.merchantReference(), evidence.currency(), evidence.amount(),
                evidence.channelStatus(), evidence.channelTxnId(), Times.odt(evidence.completedAt()),
                evidence.completedAtRaw(),
                Times.odt(evidence.collectedAt()),
                evidenceRef, reason, Times.odt(now), Times.odt(now));
        appendHistory(id, topupId, "PROPOSED", "NONE", "PENDING_APPROVAL", "OPERATOR", makerId, 1, targetStatus,
                evidence, evidenceRef, reason, "CREATED");
        return id;
    }

    public void markApproved(long id, long expectedVersion, String checkerId) {
        Instant now = clock.instant();
        int updated = jdbc.update(
                """
                UPDATE topup_manual_resolution
                   SET status = 'APPROVED',
                       version = version + 1,
                       checker_id = ?,
                       approved_at = ?,
                       updated_at = ?
                 WHERE id = ? AND status = 'PENDING_APPROVAL' AND version = ?
                """,
                checkerId, Times.odt(now), Times.odt(now), id, expectedVersion);
        if (updated != 1) {
            throw new IllegalStateException("approve update did not match pending version");
        }
    }

    public void markRejected(long id, long expectedVersion, String checkerId, String rejectReason) {
        Instant now = clock.instant();
        int updated = jdbc.update(
                """
                UPDATE topup_manual_resolution
                   SET status = 'REJECTED',
                       version = version + 1,
                       checker_id = ?,
                       reject_reason = ?,
                       rejected_at = ?,
                       updated_at = ?
                 WHERE id = ? AND status = 'PENDING_APPROVAL' AND version = ?
                """,
                checkerId, rejectReason, Times.odt(now), Times.odt(now), id, expectedVersion);
        if (updated != 1) {
            throw new IllegalStateException("reject update did not match pending version");
        }
    }

    public void supersedeByChannel(long topupId, EvidenceSnapshot evidenceOrNull) {
        Instant now = clock.instant();
        List<Proposal> pending = jdbc.query(
                "SELECT * FROM topup_manual_resolution WHERE topup_id = ? AND status = 'PENDING_APPROVAL' FOR UPDATE",
                PROPOSAL, topupId);
        for (Proposal p : pending) {
            jdbc.update(
                    """
                    UPDATE topup_manual_resolution
                       SET status = 'SUPERSEDED_BY_CHANNEL',
                           version = version + 1,
                           superseded_at = ?,
                           updated_at = ?
                     WHERE id = ? AND status = 'PENDING_APPROVAL'
                    """,
                    Times.odt(now), Times.odt(now), p.id());
            appendHistory(p.id(), topupId, "SUPERSEDED_BY_CHANNEL", "PENDING_APPROVAL", "SUPERSEDED_BY_CHANNEL",
                    "SYSTEM", "SYSTEM", p.version() + 1, p.targetStatus(),
                    evidenceOrNull, p.evidenceRef(), p.reason(), "CHANNEL_TERMINAL");
        }
    }

    public void appendHistory(long resolutionId, long topupId, String action, String oldStatus, String newStatus,
                              String actorType, String actorId, long resolutionVersion, String targetStatus,
                              EvidenceSnapshot evidence, String evidenceRef, String reason, String result) {
        Instant now = clock.instant();
        jdbc.update(
                """
                INSERT INTO topup_manual_resolution_history (
                    resolution_id, topup_id, action, old_status, new_status, actor_type, actor_id,
                    resolution_version, target_status, evidence_channel_status, evidence_amount,
                    evidence_channel_txn_id, evidence_completed_at, evidence_ref, reason, result,
                    executed_db_role, occurred_at)
                VALUES (?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?,
                        ?, ?, ?, ?, ?,
                        current_user, ?)
                """,
                resolutionId, topupId, action, oldStatus, newStatus, actorType, actorId,
                resolutionVersion, targetStatus,
                evidence == null ? null : evidence.channelStatus(),
                evidence == null ? null : evidence.amount(),
                evidence == null ? null : evidence.channelTxnId(),
                evidence == null || evidence.completedAt() == null ? null : Times.odt(evidence.completedAt()),
                evidenceRef, reason, result, Times.odt(now));
    }

    public record EvidenceSnapshot(
            String channel,
            String merchantReference,
            String currency,
            long amount,
            String channelStatus,
            String channelTxnId,
            Instant completedAt,
            String completedAtRaw,
            Instant collectedAt) {}

    private static Instant odt(OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }
}
