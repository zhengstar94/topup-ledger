package io.topupledger.reconciliation;

import io.topupledger.common.ApiException;
import io.topupledger.common.DataSourceConfig;
import io.topupledger.common.Json;
import io.topupledger.common.Times;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Reconciliation: difference detection and tracking only. It never posts entries, never changes a
 * balance or an order, and does no real settlement or bank-statement booking.
 *
 * <p>Every statement here runs on the reconciliation connection pool, i.e. as the database role
 * ledger_recon_app, inside the reconciliation transaction manager. That role has no privilege to
 * write a ledger table, so "never posts" is enforced by PostgreSQL and not only by this code.
 */
@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);
    private static final Pattern CHANNEL = Pattern.compile("[A-Z0-9][A-Z0-9_-]{0,39}");

    /** Only these judgments are looked at again by an explicit rejudge. */
    public static final Set<String> REVIEWABLE =
            Set.of("TIMING_PENDING", "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED", "STALE_PENDING");

    public record BatchView(long batchId, String channel, LocalDate settlementDay, String fileHash,
                            String fileRevision, String status, String rejectReason, Long manifestCount,
                            Long manifestTotal, Long actualCount, Long actualTotal, Long supersedesBatchId,
                            Long supersededByBatchId, Instant importedAt, Instant lastJudgedAt) {}

    public record ImportResult(BatchView batch, boolean duplicateImport, long judgmentCount) {}

    public record JudgmentView(long judgmentId, long batchId, String channel, String merchantReference,
                               String judgmentType, String direction, List<String> notes,
                               Map<String, Object> detail, String trackingStatus, String trackingNote,
                               Instant createdAt, Instant updatedAt, long judgmentVersion, Long caseId,
                               String caseStatus, Long caseVersion) {}

    public record HistoryView(long historyId, String oldType, String newType, String oldDirection,
                              String newDirection, List<String> oldNotes, List<String> newNotes, String reason,
                              Instant changedAt, long newVersion) {}

    public record FileLineView(int lineNo, String merchantReference, String channelTxnId, long amount,
                               String currency, Instant completedAt, String raw) {}

    public record JudgmentDetail(JudgmentView judgment, List<HistoryView> history, List<FileLineView> fileLines) {}

    public record RejudgeResult(long batchId, boolean readyMarkerReceived, boolean cutoffPassed, int reviewed,
                                int changed, List<JudgmentView> changedJudgments, int added,
                                List<JudgmentView> addedJudgments) {}

    private static final RowMapper<BatchView> BATCH = (rs, i) -> new BatchView(rs.getLong("id"),
            rs.getString("channel"), rs.getObject("settlement_day", LocalDate.class), rs.getString("file_hash"),
            rs.getString("file_revision"), rs.getString("status"), rs.getString("reject_reason"),
            (Long) rs.getObject("manifest_count"), (Long) rs.getObject("manifest_total"),
            (Long) rs.getObject("actual_count"), (Long) rs.getObject("actual_total"),
            (Long) rs.getObject("supersedes_batch_id"), (Long) rs.getObject("superseded_by_batch_id"),
            Times.instant(rs, "imported_at"), Times.instant(rs, "last_judged_at"));

    private final JdbcTemplate jdbc;
    private final SettlementClient client;
    private final Judge judge;
    private final Json json;
    private final Clock clock;
    private final TransactionTemplate tx;
    private final RowMapper<JudgmentView> judgmentMapper;
    private final CaseJournal cases;

    private static final String JUDGMENT_SELECT =
            "SELECT j.*, c.id AS case_id, c.case_status, c.version AS case_version "
                    + "FROM recon_judgment j LEFT JOIN recon_case c ON c.judgment_id = j.id ";

    public ReconciliationService(@Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate jdbc, SettlementClient client,
                                 Judge judge, Json json, Clock clock, CaseJournal cases,
                                 @Qualifier(DataSourceConfig.RECON_TX) PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.cases = cases;
        this.client = client;
        this.judge = judge;
        this.json = json;
        this.clock = clock;
        this.tx = new TransactionTemplate(txManager);
        this.judgmentMapper = (rs, i) -> new JudgmentView(rs.getLong("id"), rs.getLong("batch_id"),
                rs.getString("channel"), rs.getString("merchant_reference"), rs.getString("judgment_type"),
                rs.getString("direction"), notes(rs.getString("notes")), detail(rs.getString("detail")),
                rs.getString("tracking_status"), rs.getString("tracking_note"), Times.instant(rs, "created_at"),
                Times.instant(rs, "updated_at"), rs.getLong("judgment_version"), (Long) rs.getObject("case_id"),
                rs.getString("case_status"), (Long) rs.getObject("case_version"));
    }

    /** Downloads the channel's file for the day and imports it. The same file never creates a second batch. */
    public ImportResult importFile(String channel, LocalDate day) {
        if (channel == null || day == null || !CHANNEL.matcher(channel).matches()) {
            throw ApiException.badRequest("INVALID_REQUEST", "channel and settlementDay (YYYY-MM-DD) are required");
        }
        // Network first, outside any transaction.
        String content = client.fetchFile(channel, day);
        boolean readyNow = client.fetchReady(channel, day);
        String hash = sha256(content);

        return tx.execute(st -> {
            // Imports for one channel and day run one at a time.
            jdbc.query("SELECT pg_advisory_xact_lock(hashtext(?))", rs -> { }, channel + "|" + day);
            boolean ready = recordReady(channel, day, readyNow);
            Instant now = clock.instant();

            Optional<BatchView> existing = jdbc.query(
                    "SELECT * FROM recon_batch WHERE channel = ? AND settlement_day = ? AND file_hash = ?", BATCH,
                    channel, day, hash).stream().findFirst();
            if (existing.isPresent()) {
                log.info("Settlement file {} {} hash {} was already imported as batch {}", channel, day, hash,
                        existing.get().batchId());
                return new ImportResult(existing.get(), true, judgmentCount(existing.get().batchId()));
            }

            SettlementFile file = SettlementFile.parse(content, channel, day);
            if (file.rejectReason() != null) {
                // Batch-level check failed: the whole file is refused and no judgment is produced.
                Long id = jdbc.queryForObject(
                        """
                        INSERT INTO recon_batch (channel, settlement_day, file_hash, file_revision, status,
                            reject_reason, manifest_count, manifest_total, actual_count, actual_total, file_content,
                            imported_at)
                        VALUES (?, ?, ?, ?, 'REJECTED', ?, ?, ?, ?, ?, ?, ?) RETURNING id
                        """,
                        Long.class, channel, day, hash, file.revision(), file.rejectReason(), file.manifestCount(),
                        file.manifestTotal(), (long) file.lines().size(), file.actualTotal(), content,
                        Times.odt(now));
                log.warn("Settlement file {} {} rejected as batch {}: {}", channel, day, id, file.rejectReason());
                return new ImportResult(batch(id), false, 0);
            }

            // A different valid file for the same day is a correction: new batch, old one kept and marked.
            Optional<Long> previous = jdbc.queryForList(
                    "SELECT id FROM recon_batch WHERE channel = ? AND settlement_day = ? AND status = 'ACTIVE' "
                            + "FOR UPDATE", Long.class, channel, day).stream().findFirst();
            Long id = jdbc.queryForObject("SELECT nextval(pg_get_serial_sequence('recon_batch', 'id'))", Long.class);
            insertActive(id, channel, day, hash, file, content, now, previous.orElse(null));
            insertFileLines(id, file.lines());
            Map<String, Judge.Outcome> outcomes = judge.judge(id, channel, day, ready, now);
            insertJudgmentsWithCases(id, channel, outcomes.values().stream().toList(), now,
                    "import of batch " + id, false, ready, false);
            log.info("Settlement file {} {} imported as batch {} with {} judgments{}", channel, day, id,
                    outcomes.size(), previous.map(p -> ", superseding batch " + p).orElse(""));
            return new ImportResult(batch(id), false, outcomes.size());
        });
    }

    private void insertActive(long id, String channel, LocalDate day, String hash, SettlementFile file,
                              String content, Instant now, Long previous) {
        if (previous != null) {
            // The old batch stays, with its judgments and history; it only stops being the one in force.
            // (The reference to the new batch is checked at commit.)
            jdbc.update("UPDATE recon_batch SET status = 'SUPERSEDED', superseded_by_batch_id = ? WHERE id = ?", id,
                    previous);
        }
        jdbc.update(
                """
                INSERT INTO recon_batch (id, channel, settlement_day, file_hash, file_revision, status,
                    manifest_count, manifest_total, actual_count, actual_total, supersedes_batch_id, file_content,
                    imported_at, last_judged_at)
                OVERRIDING SYSTEM VALUE VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                id, channel, day, hash, file.revision(), file.manifestCount(), file.manifestTotal(),
                (long) file.lines().size(), file.actualTotal(), previous, content, Times.odt(now), Times.odt(now));
    }

    /**
     * Explicit rejudge of one batch against the facts as they are now. Only TIMING_PENDING,
     * CHANNEL_SUCCESS_INTERNAL_NOT_POSTED and STALE_PENDING judgments are reviewed; a judgment that
     * really changes gets one history row. It never creates a batch. It adds a primary judgment in
     * exactly one case: an internal order that this settlement day owns by the current facts and that
     * has no judgment in the batch yet (for example an order created on another day whose late
     * confirmation carries a channel completion time of this day). Without that scan such an order
     * would be dropped by its old day and never picked up by its new one.
     */
    public RejudgeResult rejudge(long batchId) {
        BatchView before = batch(batchId);
        requireRejudgeable(before);
        boolean readyNow = client.fetchReady(before.channel(), before.settlementDay());

        return tx.execute(st -> {
            jdbc.query("SELECT pg_advisory_xact_lock(hashtext(?))", rs -> { },
                    before.channel() + "|" + before.settlementDay());
            BatchView batch = jdbc.queryForObject("SELECT * FROM recon_batch WHERE id = ? FOR UPDATE", BATCH, batchId);
            requireRejudgeable(batch);
            boolean ready = recordReady(batch.channel(), batch.settlementDay(), readyNow);
            Instant now = clock.instant();
            boolean cutoff = Judge.cutoffPassed(batch.settlementDay(), ready, now);
            Map<String, Judge.Outcome> current = judge.judge(batchId, batch.channel(), batch.settlementDay(), ready,
                    now);

            // Lock order everywhere: batch (rejudge only) -> judgment -> case. Case handling takes the
            // judgment lock before it reads the version it approves, so a rejudge can never slip in
            // between an approval's version check and its write.
            jdbc.queryForList("SELECT id FROM recon_judgment WHERE batch_id = ? ORDER BY id FOR UPDATE", Long.class,
                    batchId);
            List<JudgmentView> reviewable = jdbc.query(JUDGMENT_SELECT + "WHERE j.batch_id = ? ORDER BY j.id",
                    judgmentMapper, batchId).stream().filter(j -> REVIEWABLE.contains(j.judgmentType())).toList();
            List<Long> reviewableIds = reviewable.stream().map(JudgmentView::judgmentId).toList();
            Map<Long, Boolean> unclaimed = cases.unclaimedByJudgmentId(reviewableIds);

            record PendingChange(JudgmentView old, String type, String direction, String notes, String detail,
                                 String reason, long newVersion, boolean systemClose) {}
            List<PendingChange> pending = new ArrayList<>();
            for (JudgmentView old : reviewable) {
                Judge.Outcome fresh = current.get(old.merchantReference());
                String type;
                String direction;
                String notes;
                String detail;
                String reason;
                if (fresh == null) {
                    // Single-sided internal order that this day no longer owns, or that has FAILED meanwhile.
                    type = "NO_LONGER_APPLICABLE";
                    direction = old.direction();
                    notes = String.join(",", old.notes());
                    detail = json.write(old.detail());
                    reason = "rejudge: the internal order is no longer an open item of this settlement day "
                            + "(FAILED, or now owned by another day)";
                } else {
                    type = fresh.type();
                    direction = fresh.direction();
                    notes = fresh.notes();
                    detail = json.write(fresh.detail());
                    reason = "rejudge: readyMarkerReceived=" + ready + ", cutoffPassed=" + cutoff
                            + ", internalStatus=" + fresh.detail().getOrDefault("internalStatus", "none");
                }
                String oldNotes = String.join(",", old.notes());
                if (type.equals(old.judgmentType()) && direction.equals(old.direction()) && notes.equals(oldNotes)) {
                    continue;
                }
                boolean settled = isSettled(type);
                long newVersion = old.judgmentVersion() + 1;
                // The technical line always follows the facts. The manual line is decided by CaseJournal:
                // only a case nobody has claimed is closed by the system; a case in manual handling is
                // never closed on the checker's behalf.
                boolean systemClose = settled && Boolean.TRUE.equals(unclaimed.get(old.judgmentId()));
                pending.add(new PendingChange(old, type, direction, notes, detail, reason, newVersion, systemClose));
            }

            if (!pending.isEmpty()) {
                var at = Times.odt(now);
                jdbc.batchUpdate(
                        """
                        UPDATE recon_judgment
                           SET judgment_type = ?, direction = ?, notes = ?, detail = ?, updated_at = ?,
                               judgment_version = ?,
                               tracking_status = CASE WHEN ? THEN 'CLOSED' ELSE tracking_status END,
                               tracking_note = CASE WHEN ? THEN 'closed by rejudge' ELSE tracking_note END
                         WHERE id = ?
                        """,
                        new BatchPreparedStatementSetter() {
                            @Override
                            public void setValues(PreparedStatement ps, int i) throws SQLException {
                                PendingChange p = pending.get(i);
                                ps.setString(1, p.type());
                                ps.setString(2, p.direction());
                                ps.setString(3, p.notes());
                                ps.setString(4, p.detail());
                                ps.setObject(5, at);
                                ps.setLong(6, p.newVersion());
                                ps.setBoolean(7, p.systemClose());
                                ps.setBoolean(8, p.systemClose());
                                ps.setLong(9, p.old().judgmentId());
                            }

                            @Override
                            public int getBatchSize() {
                                return pending.size();
                            }
                        });
                jdbc.batchUpdate(
                        """
                        INSERT INTO recon_judgment_history (judgment_id, old_type, new_type, old_direction,
                            new_direction, old_notes, new_notes, reason, changed_at, new_version)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        new BatchPreparedStatementSetter() {
                            @Override
                            public void setValues(PreparedStatement ps, int i) throws SQLException {
                                PendingChange p = pending.get(i);
                                JudgmentView old = p.old();
                                ps.setLong(1, old.judgmentId());
                                ps.setString(2, old.judgmentType());
                                ps.setString(3, p.type());
                                ps.setString(4, old.direction());
                                ps.setString(5, p.direction());
                                ps.setString(6, String.join(",", old.notes()));
                                ps.setString(7, p.notes());
                                ps.setString(8, p.reason());
                                ps.setObject(9, at);
                                ps.setLong(10, p.newVersion());
                            }

                            @Override
                            public int getBatchSize() {
                                return pending.size();
                            }
                        });
                List<CaseJournal.ChangeRequest> caseChanges = new ArrayList<>(pending.size());
                for (PendingChange p : pending) {
                    caseChanges.add(new CaseJournal.ChangeRequest(p.old().judgmentId(), p.old().judgmentType(),
                            p.type(), p.newVersion(), p.reason()));
                }
                cases.judgmentChangedMany(caseChanges, now);
            }
            List<JudgmentView> changed = pending.isEmpty() ? List.of()
                    : judgmentsByIds(pending.stream().map(p -> p.old().judgmentId()).toList());

            // Orders this day owns now that the batch has never judged. They can only be internal-only:
            // every reference in the file got its judgment at import.
            Set<String> judged = new java.util.HashSet<>(jdbc.queryForList(
                    "SELECT merchant_reference FROM recon_judgment WHERE batch_id = ?", String.class, batchId));
            List<Judge.Outcome> toAdd = new ArrayList<>();
            for (Judge.Outcome o : current.values()) {
                if (!judged.contains(o.merchantReference())) {
                    toAdd.add(o);
                }
            }
            List<Long> addedIds = insertJudgmentsWithCases(batchId, batch.channel(), toAdd, now,
                    "rejudge of batch " + batchId + " added the judgment", true, ready, cutoff);
            List<JudgmentView> added = judgmentsByIds(addedIds);
            jdbc.update("UPDATE recon_batch SET last_judged_at = ? WHERE id = ?", Times.odt(now), batchId);
            return new RejudgeResult(batchId, ready, cutoff, reviewable.size(), changed.size(), changed,
                    added.size(), added);
        });
    }

    private static void requireRejudgeable(BatchView batch) {
        if ("SUPERSEDED".equals(batch.status())) {
            throw ApiException.conflict("BATCH_SUPERSEDED", "Batch " + batch.batchId() + " was superseded by batch "
                    + batch.supersededByBatchId() + " and is not rejudged any more");
        }
        if ("REJECTED".equals(batch.status())) {
            throw ApiException.conflict("BATCH_REJECTED", "Batch " + batch.batchId() + " was rejected: "
                    + batch.rejectReason());
        }
    }

    /** Remembers the channel's ready marker once seen; returns whether it has ever been received. */
    private boolean recordReady(String channel, LocalDate day, boolean readyNow) {
        if (readyNow) {
            jdbc.update("INSERT INTO settlement_ready (channel, settlement_day, received_at) VALUES (?, ?, ?) "
                    + "ON CONFLICT DO NOTHING", channel, day, Times.odt(clock.instant()));
        }
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM settlement_ready WHERE channel = ? AND settlement_day = ?)",
                Boolean.class, channel, day));
    }

    public BatchView batch(long batchId) {
        return jdbc.query("SELECT * FROM recon_batch WHERE id = ?", BATCH, batchId).stream().findFirst()
                .orElseThrow(() -> ApiException.notFound("BATCH_NOT_FOUND", "Reconciliation batch not found"));
    }

    public List<BatchView> batches(String channel, LocalDate day) {
        StringBuilder sql = new StringBuilder("SELECT * FROM recon_batch WHERE TRUE");
        List<Object> args = new ArrayList<>();
        if (channel != null) {
            sql.append(" AND channel = ?");
            args.add(channel);
        }
        if (day != null) {
            sql.append(" AND settlement_day = ?");
            args.add(day);
        }
        return jdbc.query(sql.append(" ORDER BY id DESC LIMIT 200").toString(), BATCH, args.toArray());
    }

    public List<JudgmentView> judgments(long batchId, String type) {
        batch(batchId);
        if (type == null) {
            return jdbc.query(JUDGMENT_SELECT + "WHERE j.batch_id = ? ORDER BY j.id", judgmentMapper, batchId);
        }
        return jdbc.query(JUDGMENT_SELECT + "WHERE j.batch_id = ? AND j.judgment_type = ? ORDER BY j.id",
                judgmentMapper, batchId, type);
    }

    public List<JudgmentView> judgmentsByReference(String merchantReference) {
        return jdbc.query(JUDGMENT_SELECT + "WHERE j.merchant_reference = ? ORDER BY j.id", judgmentMapper,
                merchantReference);
    }

    public JudgmentView judgment(long judgmentId) {
        return jdbc.query(JUDGMENT_SELECT + "WHERE j.id = ?", judgmentMapper, judgmentId).stream()
                .findFirst().orElseThrow(() -> ApiException.notFound("JUDGMENT_NOT_FOUND", "Judgment not found"));
    }

    public JudgmentDetail judgmentDetail(long judgmentId) {
        JudgmentView j = judgment(judgmentId);
        List<HistoryView> history = jdbc.query(
                "SELECT * FROM recon_judgment_history WHERE judgment_id = ? ORDER BY id",
                (rs, i) -> new HistoryView(rs.getLong("id"), rs.getString("old_type"), rs.getString("new_type"),
                        rs.getString("old_direction"), rs.getString("new_direction"),
                        notes(rs.getString("old_notes")), notes(rs.getString("new_notes")), rs.getString("reason"),
                        Times.instant(rs, "changed_at"), rs.getLong("new_version")), judgmentId);
        List<FileLineView> lines = jdbc.query(
                "SELECT * FROM recon_file_line WHERE batch_id = ? AND merchant_reference = ? ORDER BY line_no",
                (rs, i) -> new FileLineView(rs.getInt("line_no"), rs.getString("merchant_reference"),
                        rs.getString("channel_txn_id"), rs.getLong("amount"), rs.getString("currency"),
                        Times.instant(rs, "completed_at"), rs.getString("raw")), j.batchId(),
                j.merchantReference());
        return new JudgmentDetail(j, history, lines);
    }

    /**
     * M4 tracking marker: OPEN or CLOSED plus a note. It does not touch the judgment or the ledger, and
     * it is not the manual handling line: it never changes case_status and it cannot stand in for a
     * maker-checker approval. Once a case is in manual handling the marker is frozen.
     */
    public JudgmentView track(long judgmentId, String status, String note) {
        if (!"OPEN".equals(status) && !"CLOSED".equals(status)) {
            throw ApiException.badRequest("INVALID_TRACKING_STATUS", "status must be OPEN or CLOSED");
        }
        judgment(judgmentId);
        return tx.execute(st -> {
            jdbc.queryForList("SELECT id FROM recon_judgment WHERE id = ? FOR UPDATE", Long.class, judgmentId);
            if (!cases.isUnclaimed(judgmentId)) {
                throw ApiException.conflict("CASE_IN_MANUAL_HANDLING", "The difference is handled as a case; "
                        + "the tracking marker cannot be changed, use the case workflow");
            }
            jdbc.update(
                    "UPDATE recon_judgment SET tracking_status = ?, tracking_note = ?, updated_at = ? WHERE id = ?",
                    status, note, Times.odt(clock.instant()), judgmentId);
            return judgment(judgmentId);
        });
    }

    static boolean isSettled(String judgmentType) {
        return "MATCHED".equals(judgmentType) || "NO_LONGER_APPLICABLE".equals(judgmentType);
    }


    /** Writes every settlement file line in one multi-row INSERT (UNNEST), preserving line order. */
    private void insertFileLines(long batchId, List<SettlementFile.Line> lines) {
        if (lines.isEmpty()) {
            return;
        }
        int n = lines.size();
        Integer[] lineNos = new Integer[n];
        String[] refs = new String[n];
        String[] txnIds = new String[n];
        Long[] amounts = new Long[n];
        String[] currencies = new String[n];
        OffsetDateTime[] completed = new OffsetDateTime[n];
        String[] raws = new String[n];
        for (int i = 0; i < n; i++) {
            SettlementFile.Line line = lines.get(i);
            lineNos[i] = i + 1;
            refs[i] = line.merchantReference();
            txnIds[i] = line.channelTxnId();
            amounts[i] = line.amount();
            currencies[i] = line.currency();
            completed[i] = Times.odt(line.completedAt());
            raws[i] = line.raw();
        }
        jdbc.execute((ConnectionCallback<Void>) conn -> {
            try (var ps = conn.prepareStatement(
                    """
                    INSERT INTO recon_file_line (batch_id, line_no, merchant_reference, channel_txn_id, amount,
                        currency, completed_at, raw)
                    SELECT ?, u.line_no, u.merchant_reference, u.channel_txn_id, u.amount, u.currency,
                           u.completed_at, u.raw
                      FROM UNNEST(?::int[], ?::text[], ?::text[], ?::bigint[], ?::text[],
                                  ?::timestamptz[], ?::text[])
                           AS u(line_no, merchant_reference, channel_txn_id, amount, currency, completed_at, raw)
                    """)) {
                ps.setLong(1, batchId);
                ps.setArray(2, conn.createArrayOf("int4", lineNos));
                ps.setArray(3, conn.createArrayOf("text", refs));
                ps.setArray(4, conn.createArrayOf("text", txnIds));
                ps.setArray(5, conn.createArrayOf("int8", amounts));
                ps.setArray(6, conn.createArrayOf("text", currencies));
                ps.setArray(7, conn.createArrayOf("timestamptz", completed));
                ps.setArray(8, conn.createArrayOf("text", raws));
                ps.executeUpdate();
            }
            return null;
        });
    }

    /**
     * Inserts judgments (and optional first history row for rejudge-added ones) in one UNNEST INSERT,
     * then opens cases for every non-MATCHED judgment. Returns inserted judgment ids in input order,
     * keyed by merchant_reference from RETURNING (not by RETURNING row order).
     */
    private List<Long> insertJudgmentsWithCases(long batchId, String channel, List<Judge.Outcome> outcomes,
                                                Instant now, String caseOrigin, boolean withHistory,
                                                boolean ready, boolean cutoff) {
        if (outcomes.isEmpty()) {
            return List.of();
        }
        int n = outcomes.size();
        String[] refs = new String[n];
        String[] types = new String[n];
        String[] directions = new String[n];
        String[] notes = new String[n];
        String[] details = new String[n];
        String[] tracking = new String[n];
        Set<String> inputRefs = new LinkedHashSet<>();
        for (int i = 0; i < n; i++) {
            Judge.Outcome o = outcomes.get(i);
            refs[i] = o.merchantReference();
            if (!inputRefs.add(refs[i])) {
                throw new IllegalStateException("duplicate merchant_reference in insert input: " + refs[i]);
            }
            types[i] = o.type();
            directions[i] = o.direction();
            notes[i] = o.notes();
            details[i] = json.write(o.detail());
            // rejudge-added judgments always start OPEN (matches previous single-row path)
            tracking[i] = "MATCHED".equals(o.type()) && !withHistory ? "CLOSED" : "OPEN";
        }
        var at = Times.odt(now);
        Map<String, Long> byRef = jdbc.execute((ConnectionCallback<Map<String, Long>>) conn -> {
            try (var ps = conn.prepareStatement(
                    """
                    INSERT INTO recon_judgment (batch_id, channel, merchant_reference, judgment_type, direction,
                        notes, detail, tracking_status, created_at, updated_at)
                    SELECT ?, ?, u.merchant_reference, u.judgment_type, u.direction, u.notes, u.detail,
                           u.tracking_status, ?, ?
                      FROM UNNEST(?::text[], ?::text[], ?::text[], ?::text[], ?::text[], ?::text[])
                           WITH ORDINALITY AS u(merchant_reference, judgment_type, direction, notes, detail,
                                               tracking_status, ord)
                     ORDER BY u.ord
                    RETURNING id, merchant_reference
                    """)) {
                ps.setLong(1, batchId);
                ps.setString(2, channel);
                ps.setObject(3, at);
                ps.setObject(4, at);
                ps.setArray(5, conn.createArrayOf("text", refs));
                ps.setArray(6, conn.createArrayOf("text", types));
                ps.setArray(7, conn.createArrayOf("text", directions));
                ps.setArray(8, conn.createArrayOf("text", notes));
                ps.setArray(9, conn.createArrayOf("text", details));
                ps.setArray(10, conn.createArrayOf("text", tracking));
                Map<String, Long> out = new LinkedHashMap<>();
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long id = rs.getLong(1);
                        String ref = rs.getString(2);
                        if (ref == null) {
                            throw new IllegalStateException("RETURNING merchant_reference was null for id " + id);
                        }
                        if (out.put(ref, id) != null) {
                            throw new IllegalStateException("duplicate merchant_reference in RETURNING: " + ref);
                        }
                    }
                }
                return out;
            }
        });
        if (byRef.size() != n) {
            throw new IllegalStateException("expected " + n + " judgment ids, got " + byRef.size());
        }
        if (!byRef.keySet().equals(inputRefs)) {
            Set<String> missing = new HashSet<>(inputRefs);
            missing.removeAll(byRef.keySet());
            Set<String> extra = new HashSet<>(byRef.keySet());
            extra.removeAll(inputRefs);
            throw new IllegalStateException("RETURNING merchant_reference set mismatch; missing=" + missing
                    + " extra=" + extra);
        }
        List<Long> ids = new ArrayList<>(n);
        for (String ref : refs) {
            Long id = byRef.get(ref);
            if (id == null) {
                throw new IllegalStateException("missing RETURNING id for merchant_reference " + ref);
            }
            ids.add(id);
        }
        if (withHistory) {
            String reasonPrefix = "rejudge: the internal order is owned by this settlement day by the current facts and had "
                    + "no judgment in this batch; ";
            jdbc.batchUpdate(
                    """
                    INSERT INTO recon_judgment_history (judgment_id, old_type, new_type, old_direction,
                        new_direction, old_notes, new_notes, reason, changed_at, new_version)
                    VALUES (?, 'NONE', ?, 'NONE', ?, '', ?, ?, ?, 1)
                    """,
                    new BatchPreparedStatementSetter() {
                        @Override
                        public void setValues(PreparedStatement ps, int i) throws SQLException {
                            Judge.Outcome o = outcomes.get(i);
                            ps.setLong(1, ids.get(i));
                            ps.setString(2, o.type());
                            ps.setString(3, o.direction());
                            ps.setString(4, o.notes());
                            ps.setString(5, reasonPrefix + "readyMarkerReceived=" + ready
                                    + ", cutoffPassed=" + cutoff
                                    + ", internalStatus=" + o.detail().get("internalStatus"));
                            ps.setObject(6, at);
                        }

                        @Override
                        public int getBatchSize() {
                            return n;
                        }
                    });
        }
        List<CaseJournal.OpenRequest> opens = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            if (!"MATCHED".equals(outcomes.get(i).type())) {
                opens.add(new CaseJournal.OpenRequest(ids.get(i), outcomes.get(i).type(), 1, caseOrigin));
            }
        }
        cases.openMany(opens, now);
        return ids;
    }

    private List<JudgmentView> judgmentsByIds(List<Long> ids) {
        if (ids.isEmpty()) {
            return List.of();
        }
        Long[] arr = ids.toArray(Long[]::new);
        List<JudgmentView> rows = jdbc.execute((ConnectionCallback<List<JudgmentView>>) conn -> {
            try (var ps = conn.prepareStatement(JUDGMENT_SELECT + "WHERE j.id = ANY (?)")) {
                ps.setArray(1, conn.createArrayOf("int8", arr));
                try (var rs = ps.executeQuery()) {
                    List<JudgmentView> list = new ArrayList<>();
                    int i = 0;
                    while (rs.next()) {
                        list.add(judgmentMapper.mapRow(rs, i++));
                    }
                    return list;
                }
            }
        });
        Map<Long, JudgmentView> byId = new LinkedHashMap<>();
        for (JudgmentView view : rows) {
            byId.put(view.judgmentId(), view);
        }
        List<JudgmentView> ordered = new ArrayList<>(ids.size());
        for (Long id : ids) {
            JudgmentView view = byId.get(id);
            if (view == null) {
                throw new IllegalStateException("judgment " + id + " missing after insert");
            }
            ordered.add(view);
        }
        return ordered;
    }


    private long judgmentCount(long batchId) {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM recon_judgment WHERE batch_id = ?", Long.class, batchId);
        return n == null ? 0 : n;
    }

    private static List<String> notes(String joined) {
        return joined == null || joined.isEmpty() ? List.of() : List.of(joined.split(","));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> detail(String text) {
        return json.read(text, LinkedHashMap.class);
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
