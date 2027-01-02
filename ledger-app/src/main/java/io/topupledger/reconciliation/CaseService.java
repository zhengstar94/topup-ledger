package io.topupledger.reconciliation;

import io.topupledger.common.ApiException;
import io.topupledger.common.DataSourceConfig;
import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Manual handling of a reconciliation difference: claim, investigate, propose (maker), review
 * (checker), close, reject, reopen. It only writes recon_case and recon_case_history, on the
 * reconciliation connection (database role ledger_recon_app). It never posts an entry, never
 * changes a balance or an order, and never rewrites the technical judgment.
 *
 * <p>Every write: lock the judgment row, lock the case row, compare the expected case version,
 * check the transition, update the case with version + 1 and append one history row - all in one
 * database transaction.
 */
@Service
public class CaseService {

    public static final String OPERATOR_HEADER = "X-Operator-Id";

    private static final Pattern OPERATOR = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._@-]{0,63}");
    private static final Pattern CLASSIFICATION = Pattern.compile("[A-Z][A-Z0-9_]{2,63}");
    /** Statuses from which a proposal can be sent to a checker. PENDING_APPROVAL is not one of them. */
    private static final Set<String> PROPOSABLE = Set.of("CLAIMED", "INVESTIGATING", "REOPENED");
    public static final Set<String> STATUSES = Set.of("OPEN", "CLAIMED", "INVESTIGATING", "PENDING_APPROVAL",
            "RESOLVED_CLOSED", "REOPENED", "SYSTEM_CLOSED");

    public record Proposal(String makerId, Long judgmentVersion, String classificationCode,
                           String evidenceReference, String conclusion, Instant proposedAt) {}

    public record Resolution(String makerId, String checkerId, Long approvedJudgmentVersion,
                             String classificationCode, String evidenceReference, String conclusion,
                             Instant resolvedAt) {}

    public record CaseView(long caseId, long judgmentId, long batchId, String channel, String merchantReference,
                           String judgmentType, long judgmentVersion, String caseStatus, long version,
                           String claimedBy, Proposal proposal, Resolution resolution, Instant openedAt,
                           Instant updatedAt) {}

    public record CaseHistoryView(long historyId, long eventSeq, String action, String oldStatus, String newStatus,
                                  String actorType, String actorId, String reason, String classificationCode,
                                  String evidenceReference, String conclusion, String judgmentType,
                                  long judgmentVersion, long caseVersion, String makerId, String checkerId,
                                  Long approvedJudgmentVersion, String executedDbRole, Instant occurredAt) {}

    public record CaseDetail(CaseView caseView, List<CaseHistoryView> history) {}

    private static final String CASE_SELECT =
            """
            SELECT c.*, j.batch_id, j.channel, j.merchant_reference, j.judgment_type, j.judgment_version
              FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
            """;

    private static final RowMapper<CaseView> CASE = (rs, i) -> new CaseView(rs.getLong("id"),
            rs.getLong("judgment_id"), rs.getLong("batch_id"), rs.getString("channel"),
            rs.getString("merchant_reference"), rs.getString("judgment_type"), rs.getLong("judgment_version"),
            rs.getString("case_status"), rs.getLong("version"), rs.getString("claimed_by"),
            rs.getString("maker_id") == null ? null : new Proposal(rs.getString("maker_id"),
                    (Long) rs.getObject("proposal_judgment_version"), rs.getString("proposal_classification"),
                    rs.getString("proposal_evidence_ref"), rs.getString("proposal_conclusion"),
                    Times.instant(rs, "proposed_at")),
            rs.getString("checker_id") == null ? null : new Resolution(rs.getString("resolution_maker_id"),
                    rs.getString("checker_id"), (Long) rs.getObject("approved_judgment_version"),
                    rs.getString("resolution_classification"), rs.getString("resolution_evidence_ref"),
                    rs.getString("resolution_conclusion"), Times.instant(rs, "resolved_at")),
            Times.instant(rs, "opened_at"), Times.instant(rs, "updated_at"));

    private static final RowMapper<CaseHistoryView> HISTORY = (rs, i) -> new CaseHistoryView(rs.getLong("id"),
            rs.getLong("event_seq"), rs.getString("action"), rs.getString("old_status"), rs.getString("new_status"),
            rs.getString("actor_type"), rs.getString("actor_id"), rs.getString("reason"),
            rs.getString("classification"), rs.getString("evidence_ref"), rs.getString("conclusion"),
            rs.getString("judgment_type"), rs.getLong("judgment_version"), rs.getLong("case_version"),
            rs.getString("maker_id"), rs.getString("checker_id"), (Long) rs.getObject("approved_judgment_version"),
            rs.getString("executed_db_role"), Times.instant(rs, "occurred_at"));

    private final JdbcTemplate jdbc;
    private final CaseJournal journal;
    private final Clock clock;
    private final TransactionTemplate tx;

    public CaseService(@Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate jdbc, CaseJournal journal, Clock clock,
                       @Qualifier(DataSourceConfig.RECON_TX) PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.journal = journal;
        this.clock = clock;
        this.tx = new TransactionTemplate(txManager);
    }

    /**
     * Validates operator identifier format. On HTTP write endpoints, {@code OpsAuthInterceptor} derives the
     * trusted operator identity from the Bearer token and treats {@code X-Operator-Id} only as an optional
     * consistency header (ADR-14).
     */
    public static String requireOperator(String operatorId) {
        if (operatorId == null || !OPERATOR.matcher(operatorId.trim()).matches()) {
            throw ApiException.badRequest("INVALID_OPERATOR_ID",
                    OPERATOR_HEADER + " must be 1..64 characters of letters, digits, '.', '_', '@' or '-'");
        }
        return operatorId.trim();
    }

    // ---- reads ---------------------------------------------------------------------------------------

    public List<CaseView> cases(String status, String judgmentType, Long batchId, String merchantReference) {
        StringBuilder sql = new StringBuilder(CASE_SELECT).append(" WHERE TRUE");
        List<Object> args = new ArrayList<>();
        if (status != null) {
            if (!STATUSES.contains(status)) {
                throw ApiException.badRequest("INVALID_CASE_STATUS", "Unknown case status");
            }
            sql.append(" AND c.case_status = ?");
            args.add(status);
        }
        if (judgmentType != null) {
            sql.append(" AND j.judgment_type = ?");
            args.add(judgmentType);
        }
        if (batchId != null) {
            sql.append(" AND j.batch_id = ?");
            args.add(batchId);
        }
        if (merchantReference != null) {
            sql.append(" AND j.merchant_reference = ?");
            args.add(merchantReference);
        }
        return jdbc.query(sql.append(" ORDER BY c.id DESC LIMIT 500").toString(), CASE, args.toArray());
    }

    public CaseView get(long caseId) {
        return jdbc.query(CASE_SELECT + " WHERE c.id = ?", CASE, caseId).stream().findFirst()
                .orElseThrow(() -> ApiException.notFound("CASE_NOT_FOUND", "Case not found"));
    }

    public CaseDetail detail(long caseId) {
        return new CaseDetail(get(caseId), history(caseId));
    }

    public List<CaseHistoryView> history(long caseId) {
        return jdbc.query("SELECT * FROM recon_case_history WHERE case_id = ? ORDER BY id", HISTORY, caseId);
    }

    public List<CaseDetail> detailsByReference(String merchantReference) {
        return jdbc.query(CASE_SELECT + " WHERE j.merchant_reference = ? ORDER BY c.id", CASE, merchantReference)
                .stream().map(c -> new CaseDetail(c, history(c.caseId()))).toList();
    }

    // ---- writes --------------------------------------------------------------------------------------

    /** OPEN -> CLAIMED. */
    public CaseView claim(long caseId, String operator, Long expectedVersion) {
        return write(caseId, expectedVersion, c -> {
            requireStatus(c, Set.of("OPEN"), "claimed");
            Instant now = clock.instant();
            jdbc.update("UPDATE recon_case SET case_status = 'CLAIMED', claimed_by = ?, version = ?, updated_at = ? "
                    + "WHERE id = ?", operator, c.version() + 1, Times.odt(now), caseId);
            journal.append(entry(c, "CLAIMED", "CLAIMED", operator, null, null, null, null, null, null, null, now));
            return null;
        });
    }

    /** CLAIMED / INVESTIGATING / REOPENED -> INVESTIGATING, with an investigation note. */
    public CaseView note(long caseId, String operator, Long expectedVersion, String note) {
        String text = requireText(note, "NOTE_REQUIRED", "note");
        return write(caseId, expectedVersion, c -> {
            requireStatus(c, PROPOSABLE, "investigated");
            Instant now = clock.instant();
            jdbc.update("UPDATE recon_case SET case_status = 'INVESTIGATING', version = ?, updated_at = ? "
                    + "WHERE id = ?", c.version() + 1, Times.odt(now), caseId);
            journal.append(entry(c, "NOTE_ADDED", "INVESTIGATING", operator, text, null, null, null, null, null,
                    null, now));
            return null;
        });
    }

    /**
     * CLAIMED / INVESTIGATING / REOPENED -> PENDING_APPROVAL. The caller becomes the maker of the
     * pending proposal and the proposal is tied to the judgment version in force right now.
     */
    public CaseView propose(long caseId, String operator, Long expectedVersion, String classification,
                            String evidenceRef, String conclusion) {
        if (classification == null || !CLASSIFICATION.matcher(classification).matches()) {
            throw ApiException.badRequest("INVALID_CLASSIFICATION",
                    "classificationCode must match [A-Z][A-Z0-9_]{2,63}");
        }
        String evidence = requireText(evidenceRef, "EVIDENCE_REQUIRED", "evidenceReference");
        String text = requireText(conclusion, "CONCLUSION_REQUIRED", "conclusion");
        return write(caseId, expectedVersion, c -> {
            if ("PENDING_APPROVAL".equals(c.caseStatus())) {
                throw ApiException.conflict("PROPOSAL_ALREADY_PENDING", "A proposal is waiting for a checker; "
                        + "it cannot be overwritten. The checker has to reject it first");
            }
            requireStatus(c, PROPOSABLE, "proposed for closing");
            requireClosable(c);
            Instant now = clock.instant();
            jdbc.update(
                    """
                    UPDATE recon_case
                       SET case_status = 'PENDING_APPROVAL', maker_id = ?, proposal_judgment_version = ?,
                           proposal_classification = ?, proposal_evidence_ref = ?, proposal_conclusion = ?,
                           proposed_at = ?, version = ?, updated_at = ?
                     WHERE id = ?
                    """,
                    operator, c.judgmentVersion(), classification, evidence, text, Times.odt(now), c.version() + 1,
                    Times.odt(now), caseId);
            journal.append(entry(c, "PROPOSAL_SUBMITTED", "PENDING_APPROVAL", operator, null, classification,
                    evidence, text, operator, null, null, now));
            return null;
        });
    }

    /** PENDING_APPROVAL -> INVESTIGATING, with the checker's reason. The rejected proposal stays in the history. */
    public CaseView reject(long caseId, String operator, Long expectedVersion, String reason) {
        String text = requireText(reason, "REASON_REQUIRED", "reason");
        return write(caseId, expectedVersion, c -> {
            requireStatus(c, Set.of("PENDING_APPROVAL"), "rejected");
            Instant now = clock.instant();
            jdbc.update("UPDATE recon_case SET case_status = 'INVESTIGATING', version = ?, updated_at = ? "
                    + "WHERE id = ?", c.version() + 1, Times.odt(now), caseId);
            journal.append(entry(c, "REJECTED", "INVESTIGATING", operator, text, c.proposal().classificationCode(),
                    c.proposal().evidenceReference(), c.proposal().conclusion(), c.proposal().makerId(), null, null,
                    now));
            return null;
        });
    }

    /**
     * PENDING_APPROVAL -> RESOLVED_CLOSED. In one transaction, holding the judgment lock a rejudge
     * needs: the checker is not the maker, the judgment version still is the one the proposal was
     * made on, the case is closed and the approval row binds (maker, checker, judgment version).
     */
    public CaseView approve(long caseId, String operator, Long expectedVersion) {
        return write(caseId, expectedVersion, c -> {
            requireStatus(c, Set.of("PENDING_APPROVAL"), "approved");
            Proposal p = c.proposal();
            if (operator.equals(p.makerId())) {
                throw new ApiException(HttpStatus.FORBIDDEN, "SELF_APPROVAL_FORBIDDEN",
                        "The maker of a proposal cannot approve it; another operator has to");
            }
            if (c.judgmentVersion() != p.judgmentVersion()) {
                throw ApiException.conflict("PROPOSAL_STALE", "The technical judgment changed after the proposal "
                        + "was made (proposal on judgment version " + p.judgmentVersion() + ", now "
                        + c.judgmentVersion() + "). Reject the proposal; it has to be made again on the current facts");
            }
            requireClosable(c);
            Instant now = clock.instant();
            jdbc.update(
                    """
                    UPDATE recon_case
                       SET case_status = 'RESOLVED_CLOSED', resolution_maker_id = maker_id, checker_id = ?,
                           approved_judgment_version = proposal_judgment_version,
                           resolution_classification = proposal_classification,
                           resolution_evidence_ref = proposal_evidence_ref,
                           resolution_conclusion = proposal_conclusion, resolved_at = ?, version = ?, updated_at = ?
                     WHERE id = ?
                    """,
                    operator, Times.odt(now), c.version() + 1, Times.odt(now), caseId);
            journal.append(entry(c, "APPROVED", "RESOLVED_CLOSED", operator, null, p.classificationCode(),
                    p.evidenceReference(), p.conclusion(), p.makerId(), operator, p.judgmentVersion(), now));
            return null;
        });
    }

    /** RESOLVED_CLOSED -> REOPENED, with a reason. The earlier approval stays in the history. */
    public CaseView reopen(long caseId, String operator, Long expectedVersion, String reason) {
        String text = requireText(reason, "REASON_REQUIRED", "reason");
        return write(caseId, expectedVersion, c -> {
            requireStatus(c, Set.of("RESOLVED_CLOSED"), "reopened");
            Instant now = clock.instant();
            jdbc.update("UPDATE recon_case SET case_status = 'REOPENED', version = ?, updated_at = ? WHERE id = ?",
                    c.version() + 1, Times.odt(now), caseId);
            journal.append(entry(c, "REOPENED", "REOPENED", operator, text, null, null, null, null, null, null,
                    now));
            return null;
        });
    }

    // ---- shared ---------------------------------------------------------------------------------------

    private CaseView write(long caseId, Long expectedVersion, Function<CaseView, Void> action) {
        if (expectedVersion == null) {
            throw ApiException.badRequest("EXPECTED_VERSION_REQUIRED", "expectedVersion is required");
        }
        return tx.execute(st -> {
            Long judgmentId = jdbc.queryForList("SELECT judgment_id FROM recon_case WHERE id = ?", Long.class, caseId)
                    .stream().findFirst()
                    .orElseThrow(() -> ApiException.notFound("CASE_NOT_FOUND", "Case not found"));
            // same lock order as a rejudge: judgment first, then the case
            jdbc.queryForList("SELECT id FROM recon_judgment WHERE id = ? FOR UPDATE", Long.class, judgmentId);
            jdbc.queryForList("SELECT id FROM recon_case WHERE id = ? FOR UPDATE", Long.class, caseId);
            CaseView current = get(caseId);
            if (current.version() != expectedVersion) {
                throw ApiException.conflict("CASE_VERSION_CONFLICT", "The case was changed by someone else: expected "
                        + "version " + expectedVersion + ", current version " + current.version());
            }
            action.apply(current);
            return get(caseId);
        });
    }

    private static void requireStatus(CaseView c, Set<String> allowed, String verb) {
        if (!allowed.contains(c.caseStatus())) {
            throw ApiException.conflict("INVALID_CASE_TRANSITION", "A case in status " + c.caseStatus()
                    + " cannot be " + verb + " (allowed from: " + String.join(", ", new java.util.TreeSet<>(allowed))
                    + ")");
        }
    }

    /** Before the cutoff "not there yet" is not a finding: nobody may close it by hand as if it were fine. */
    private static void requireClosable(CaseView c) {
        if ("TIMING_PENDING".equals(c.judgmentType())) {
            throw ApiException.conflict("TIMING_PENDING_NOT_CLOSABLE", "The judgment is TIMING_PENDING: the cutoff "
                    + "has not passed, so the difference cannot be closed manually. Rejudge after the cutoff");
        }
    }

    private static String requireText(String value, String code, String field) {
        if (value == null || value.isBlank()) {
            throw ApiException.badRequest(code, field + " must not be empty");
        }
        if (value.length() > 2000) {
            throw ApiException.badRequest(code, field + " must be at most 2000 characters");
        }
        return value.trim();
    }

    private static CaseJournal.Entry entry(CaseView c, String action, String newStatus, String operator,
                                           String reason, String classification, String evidenceRef,
                                           String conclusion, String makerId, String checkerId,
                                           Long approvedJudgmentVersion, Instant now) {
        return new CaseJournal.Entry(c.caseId(), c.judgmentId(), action, c.caseStatus(), newStatus, "OPERATOR",
                operator, reason, classification, evidenceRef, conclusion, c.judgmentType(), c.judgmentVersion(),
                c.version() + 1, makerId, checkerId, approvedJudgmentVersion, now);
    }
}
