package io.topupledger.reconciliation;

import io.topupledger.common.DataSourceConfig;
import io.topupledger.common.Times;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * The system's side of the manual handling line, plus the single place that appends to the
 * immutable case history. Called inside the caller's reconciliation transaction, with the judgment
 * row already locked.
 */
@Component
public class CaseJournal {

    public static final String SYSTEM_ACTOR = "system:reconciliation";

    /** One history row. Null fields are simply not relevant for the action. */
    public record Entry(long caseId, long judgmentId, String action, String oldStatus, String newStatus,
                        String actorType, String actorId, String reason, String classification, String evidenceRef,
                        String conclusion, String judgmentType, long judgmentVersion, long caseVersion,
                        String makerId, String checkerId, Long approvedJudgmentVersion, Instant at) {}

    /** One new difference to open as a case (batch import / rejudge add). */
    public record OpenRequest(long judgmentId, String judgmentType, long judgmentVersion, String origin) {}

    private final JdbcTemplate jdbc;

    public CaseJournal(@Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Appends one row. executed_db_role is not in the column list: the database trigger writes it. */
    public void append(Entry e) {
        jdbc.update(
                """
                INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, actor_type,
                    actor_id, reason, classification, evidence_ref, conclusion, judgment_type, judgment_version,
                    case_version, maker_id, checker_id, approved_judgment_version, occurred_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                e.caseId(), e.judgmentId(), e.action(), e.oldStatus(), e.newStatus(), e.actorType(), e.actorId(),
                e.reason(), e.classification(), e.evidenceRef(), e.conclusion(), e.judgmentType(),
                e.judgmentVersion(), e.caseVersion(), e.makerId(), e.checkerId(), e.approvedJudgmentVersion(),
                Times.odt(e.at()));
    }

    /** A new difference: its case starts OPEN at version 1. */
    public void open(long judgmentId, String judgmentType, long judgmentVersion, String origin, Instant now) {
        openMany(List.of(new OpenRequest(judgmentId, judgmentType, judgmentVersion, origin)), now);
    }

    /**
     * Opens many cases in two round-trips (cases then history). Same semantics as {@link #open}: each
     * difference starts OPEN at case version 1; {@code executed_db_role} still comes from the DB trigger.
     */
    public void openMany(List<OpenRequest> requests, Instant now) {
        if (requests.isEmpty()) {
            return;
        }
        OffsetDateTime at = Times.odt(now);
        long[] judgmentIds = new long[requests.size()];
        for (int i = 0; i < requests.size(); i++) {
            judgmentIds[i] = requests.get(i).judgmentId();
        }
        // Insert cases preserving input order via ORDINALITY, then map judgment_id -> case_id.
        List<Map<String, Object>> created = jdbc.execute((ConnectionCallback<List<Map<String, Object>>>) conn -> {
            try (var ps = conn.prepareStatement(
                    """
                    INSERT INTO recon_case (judgment_id, case_status, opened_at, updated_at)
                    SELECT jid, 'OPEN', ?, ?
                      FROM UNNEST(?) WITH ORDINALITY AS t(jid, ord)
                     ORDER BY ord
                    RETURNING id, judgment_id
                    """)) {
                ps.setObject(1, at);
                ps.setObject(2, at);
                ps.setArray(3, conn.createArrayOf("int8", toLongObjects(judgmentIds)));
                List<Map<String, Object>> rows = new ArrayList<>();
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Map<String, Object> row = new HashMap<>();
                        row.put("id", rs.getLong("id"));
                        row.put("judgment_id", rs.getLong("judgment_id"));
                        rows.add(row);
                    }
                }
                return rows;
            }
        });
        Map<Long, Long> caseByJudgment = new HashMap<>(created.size() * 2);
        for (Map<String, Object> row : created) {
            caseByJudgment.put(((Number) row.get("judgment_id")).longValue(),
                    ((Number) row.get("id")).longValue());
        }
        jdbc.batchUpdate(
                """
                INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, actor_type,
                    actor_id, reason, classification, evidence_ref, conclusion, judgment_type, judgment_version,
                    case_version, maker_id, checker_id, approved_judgment_version, occurred_at)
                VALUES (?, ?, 'OPENED', 'NONE', 'OPEN', 'SYSTEM', ?, ?, NULL, NULL, NULL, ?, ?, 1,
                    NULL, NULL, NULL, ?)
                """,
                requests, requests.size(), (ps, req) -> {
                    Long caseId = caseByJudgment.get(req.judgmentId());
                    if (caseId == null) {
                        throw new IllegalStateException("case missing for judgment " + req.judgmentId());
                    }
                    ps.setLong(1, caseId);
                    ps.setLong(2, req.judgmentId());
                    ps.setString(3, SYSTEM_ACTOR);
                    ps.setString(4, req.origin());
                    ps.setString(5, req.judgmentType());
                    ps.setLong(6, req.judgmentVersion());
                    ps.setObject(7, at);
                });
    }

    /** True when no operator has taken the difference: no case, or a case that is OPEN or SYSTEM_CLOSED. */
    public boolean isUnclaimed(long judgmentId) {
        List<String> status = jdbc.queryForList("SELECT case_status FROM recon_case WHERE judgment_id = ?",
                String.class, judgmentId);
        return status.isEmpty() || "OPEN".equals(status.get(0)) || "SYSTEM_CLOSED".equals(status.get(0));
    }

    /**
     * Batch form of {@link #isUnclaimed(long)} for every judgment id in {@code judgmentIds}. Missing
     * cases count as unclaimed.
     */
    public Map<Long, Boolean> unclaimedByJudgmentId(List<Long> judgmentIds) {
        Map<Long, Boolean> out = new HashMap<>(judgmentIds.size() * 2);
        for (Long id : judgmentIds) {
            out.put(id, true);
        }
        if (judgmentIds.isEmpty()) {
            return out;
        }
        for (Map<String, Object> row : queryByJudgmentIds(
                "SELECT judgment_id, case_status FROM recon_case WHERE judgment_id = ANY (?)", judgmentIds)) {
            String status = (String) row.get("case_status");
            boolean unclaimed = "OPEN".equals(status) || "SYSTEM_CLOSED".equals(status);
            out.put(((Number) row.get("judgment_id")).longValue(), unclaimed);
        }
        return out;
    }

    /**
     * A rejudge really changed the technical judgment. What that means for the manual line:
     * <ul>
     *   <li>OPEN (nobody claimed it) and now settled: the system closes it, as M4 always did.</li>
     *   <li>in manual handling (CLAIMED, INVESTIGATING, PENDING_APPROVAL, REOPENED): the status, the
     *       proposal and the case version stay exactly as they are; only a system history row is added.
     *       A pending proposal now refers to an old judgment version and can no longer be approved.</li>
     *   <li>RESOLVED_CLOSED and the new judgment is an unresolved difference: reopened by the system
     *       (a SYSTEM_CLOSED one goes back to OPEN).</li>
     * </ul>
     */
    public void judgmentChanged(long judgmentId, String oldType, String newType, long newVersion, String reason,
                                Instant now) {
        judgmentChangedMany(List.of(new ChangeRequest(judgmentId, oldType, newType, newVersion, reason)), now);
    }

    /** One technical judgment change to apply on the manual line. */
    public record ChangeRequest(long judgmentId, String oldType, String newType, long newVersion, String reason) {}

    /**
     * Applies many {@link #judgmentChanged} updates with shared lookups and batched writes. Semantics
     * per judgment are identical to the single-row method (including four-eyes: claimed / pending-review
     * cases are never auto-closed).
     */
    public void judgmentChangedMany(List<ChangeRequest> changes, Instant now) {
        if (changes.isEmpty()) {
            return;
        }
        OffsetDateTime at = Times.odt(now);
        List<Long> judgmentIds = changes.stream().map(ChangeRequest::judgmentId).toList();
        Map<Long, Map<String, Object>> cases = new HashMap<>();
        for (Map<String, Object> row : queryByJudgmentIds(
                "SELECT id, judgment_id, case_status, version FROM recon_case WHERE judgment_id = ANY (?) ORDER BY id FOR UPDATE",
                judgmentIds)) {
            cases.put(((Number) row.get("judgment_id")).longValue(), row);
        }

        List<OpenRequest> toOpen = new ArrayList<>();
        List<Object[]> statusUpdates = new ArrayList<>();
        List<Entry> history = new ArrayList<>();

        for (ChangeRequest ch : changes) {
            Map<String, Object> row = cases.get(ch.judgmentId());
            if (row == null) {
                if (!settled(ch.newType())) {
                    toOpen.add(new OpenRequest(ch.judgmentId(), ch.newType(), ch.newVersion(), ch.reason()));
                }
                continue;
            }
            long caseId = ((Number) row.get("id")).longValue();
            String status = (String) row.get("case_status");
            long version = ((Number) row.get("version")).longValue();
            boolean settled = settled(ch.newType());
            String why = "technical judgment " + ch.oldType() + " -> " + ch.newType() + " (judgment version "
                    + ch.newVersion() + "); " + ch.reason();

            String action;
            String newStatus;
            if ("OPEN".equals(status) && settled) {
                action = "SYSTEM_CLOSED";
                newStatus = "SYSTEM_CLOSED";
            } else if ("SYSTEM_CLOSED".equals(status) && !settled) {
                action = "SYSTEM_REOPENED";
                newStatus = "OPEN";
            } else if ("RESOLVED_CLOSED".equals(status) && !settled) {
                action = "SYSTEM_REOPENED";
                newStatus = "REOPENED";
            } else {
                action = "SYSTEM_FACT_CHANGED";
                newStatus = status;
            }
            long newCaseVersion = version;
            if (!newStatus.equals(status)) {
                newCaseVersion = version + 1;
                statusUpdates.add(new Object[] {newStatus, newCaseVersion, at, caseId});
            }
            history.add(new Entry(caseId, ch.judgmentId(), action, status, newStatus, "SYSTEM", SYSTEM_ACTOR, why,
                    null, null, null, ch.newType(), ch.newVersion(), newCaseVersion, null, null, null, now));
        }

        if (!statusUpdates.isEmpty()) {
            jdbc.batchUpdate("UPDATE recon_case SET case_status = ?, version = ?, updated_at = ? WHERE id = ?",
                    statusUpdates);
        }
        if (!history.isEmpty()) {
            appendMany(history);
        }
        openMany(toOpen, now);
    }

    private void appendMany(List<Entry> entries) {
        jdbc.batchUpdate(
                """
                INSERT INTO recon_case_history (case_id, judgment_id, action, old_status, new_status, actor_type,
                    actor_id, reason, classification, evidence_ref, conclusion, judgment_type, judgment_version,
                    case_version, maker_id, checker_id, approved_judgment_version, occurred_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                entries, entries.size(), (PreparedStatement ps, Entry e) -> {
                    ps.setLong(1, e.caseId());
                    ps.setLong(2, e.judgmentId());
                    ps.setString(3, e.action());
                    ps.setString(4, e.oldStatus());
                    ps.setString(5, e.newStatus());
                    ps.setString(6, e.actorType());
                    ps.setString(7, e.actorId());
                    ps.setString(8, e.reason());
                    ps.setString(9, e.classification());
                    ps.setString(10, e.evidenceRef());
                    ps.setString(11, e.conclusion());
                    ps.setString(12, e.judgmentType());
                    ps.setLong(13, e.judgmentVersion());
                    ps.setLong(14, e.caseVersion());
                    ps.setString(15, e.makerId());
                    ps.setString(16, e.checkerId());
                    if (e.approvedJudgmentVersion() == null) {
                        ps.setObject(17, null);
                    } else {
                        ps.setLong(17, e.approvedJudgmentVersion());
                    }
                    ps.setObject(18, Times.odt(e.at()));
                });
    }


    private List<Map<String, Object>> queryByJudgmentIds(String sql, List<Long> judgmentIds) {
        if (judgmentIds.isEmpty()) {
            return List.of();
        }
        Long[] ids = judgmentIds.toArray(Long[]::new);
        return jdbc.execute((ConnectionCallback<List<Map<String, Object>>>) conn -> {
            try (var ps = conn.prepareStatement(sql)) {
                ps.setArray(1, conn.createArrayOf("int8", ids));
                List<Map<String, Object>> rows = new ArrayList<>();
                try (var rs = ps.executeQuery()) {
                    var meta = rs.getMetaData();
                    int cols = meta.getColumnCount();
                    while (rs.next()) {
                        Map<String, Object> row = new HashMap<>();
                        for (int c = 1; c <= cols; c++) {
                            row.put(meta.getColumnLabel(c), rs.getObject(c));
                        }
                        rows.add(row);
                    }
                }
                return rows;
            }
        });
    }

    private static Long[] toLongObjects(long[] values) {
        Long[] out = new Long[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    private static boolean settled(String judgmentType) {
        return ReconciliationService.isSettled(judgmentType);
    }
}
