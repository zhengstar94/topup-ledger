package io.topupledger.reconciliation;

import io.topupledger.common.DataSourceConfig;
import io.topupledger.common.Times;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Computes the primary judgment for every (channel, merchant_reference) of a batch from the facts
 * as they are now: the batch's file lines and the current internal orders. Historical exception
 * records never decide the judgment; they only become notes.
 */
@Component
public class Judge {

    public static final String NOTE_REVERSED = "INTERNALLY_REVERSED";
    public static final String NOTE_CONFLICT = "CHANNEL_CONFLICT_ON_RECORD";
    /** The internal order is FAILED while the channel reports it as settled: a status conflict on top of the main finding. */
    public static final String NOTE_INTERNAL_FAILED = "INTERNAL_STATUS_FAILED";

    public record Outcome(String merchantReference, String type, String direction, String notes,
                          Map<String, Object> detail) {}

    private record Internal(String status, long amount, String channelTxnId, LocalDate attributedDay,
                            boolean reversed, boolean conflict) {}

    private record FileLine(String channelTxnId, long amount) {}

    private final JdbcTemplate jdbc;

    public Judge(@Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** One single-sided record may be called missing only after the ready marker AND the end of UTC day D+1. */
    public static boolean cutoffPassed(LocalDate day, boolean ready, Instant now) {
        return ready && !now.isBefore(day.plusDays(2).atStartOfDay(ZoneOffset.UTC).toInstant());
    }

    public Map<String, Outcome> judge(long batchId, String channel, LocalDate day, boolean ready, Instant now) {
        boolean cutoff = cutoffPassed(day, ready, now);

        Map<String, List<FileLine>> file = new LinkedHashMap<>();
        jdbc.query("SELECT merchant_reference, channel_txn_id, amount FROM recon_file_line WHERE batch_id = ? "
                + "ORDER BY line_no", rs -> {
            file.computeIfAbsent(rs.getString(1), k -> new ArrayList<>())
                    .add(new FileLine(rs.getString(2), rs.getLong(3)));
        }, batchId);

        // Internal orders that matter: every order named in the file, plus every order this day owns.
        // Ownership: confirmed orders by the channel's completion time, unconfirmed ones by creation time (UTC).
        Map<String, Internal> internal = new LinkedHashMap<>();
        jdbc.query(
                """
                SELECT o.merchant_reference, o.status, o.amount, o.channel_txn_id,
                       COALESCE(o.channel_completed_at, o.created_at) AS attributed_at,
                       EXISTS (SELECT 1 FROM reversal_order r WHERE r.topup_id = o.id AND r.status = 'SUCCEEDED')
                           AS reversed,
                       EXISTS (SELECT 1 FROM exception_record x WHERE x.type = 'CHANNEL_CONFLICT'
                                  AND x.business_id = o.merchant_reference AND x.channel = o.channel) AS conflict
                  FROM topup_order o
                 WHERE o.channel = ?
                   AND (o.merchant_reference IN (SELECT merchant_reference FROM recon_file_line WHERE batch_id = ?)
                        OR (COALESCE(o.channel_completed_at, o.created_at) AT TIME ZONE 'UTC')::date = ?)
                 ORDER BY o.id
                """,
                rs -> {
                    internal.put(rs.getString("merchant_reference"), new Internal(rs.getString("status"),
                            rs.getLong("amount"), rs.getString("channel_txn_id"),
                            Times.instant(rs, "attributed_at").atOffset(ZoneOffset.UTC).toLocalDate(),
                            rs.getBoolean("reversed"), rs.getBoolean("conflict")));
                }, channel, batchId, day);

        Map<String, Outcome> outcomes = new LinkedHashMap<>();
        for (Map.Entry<String, List<FileLine>> e : file.entrySet()) {
            String ref = e.getKey();
            List<FileLine> lines = e.getValue();
            Internal order = internal.get(ref);
            String direction = order != null && "SUCCEEDED".equals(order.status()) ? "BOTH" : "CHANNEL_ONLY";
            String type;
            if (lines.size() > 1) {
                type = "DUPLICATE";
            } else if (order == null) {
                type = cutoff ? "INTERNAL_ORDER_MISSING" : "TIMING_PENDING";
            } else if (order.channelTxnId() != null && !lines.get(0).channelTxnId().isEmpty()
                    && !order.channelTxnId().equals(lines.get(0).channelTxnId())) {
                type = "TXN_ID_MISMATCH";
            } else if (lines.get(0).amount() != order.amount()) {
                type = "AMOUNT_MISMATCH";
            } else {
                type = switch (order.status()) {
                    case "SUCCEEDED" -> "MATCHED";
                    case "PENDING" -> "CHANNEL_SUCCESS_INTERNAL_NOT_POSTED";
                    default -> "STATUS_CONFLICT";
                };
            }
            outcomes.put(ref, outcome(ref, type, direction, order, lines, day, ready, cutoff));
        }
        for (Map.Entry<String, Internal> e : internal.entrySet()) {
            Internal order = e.getValue();
            if (file.containsKey(e.getKey()) || !order.attributedDay().equals(day)) {
                continue;
            }
            String type = switch (order.status()) {
                case "SUCCEEDED" -> cutoff ? "CHANNEL_RECORD_MISSING" : "TIMING_PENDING";
                case "PENDING" -> cutoff ? "STALE_PENDING" : "TIMING_PENDING";
                default -> null; // FAILED and absent from the file is normal
            };
            if (type != null) {
                outcomes.put(e.getKey(), outcome(e.getKey(), type, "INTERNAL_ONLY", order, List.of(), day, ready,
                        cutoff));
            }
        }
        return outcomes;
    }

    private static Outcome outcome(String ref, String type, String direction, Internal order, List<FileLine> lines,
                                   LocalDate day, boolean ready, boolean cutoff) {
        TreeSet<String> notes = new TreeSet<>();
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("settlementDay", day.toString());
        detail.put("readyMarkerReceived", ready);
        detail.put("cutoffPassed", cutoff);
        detail.put("fileLineCount", lines.size());
        if (!lines.isEmpty()) {
            detail.put("fileAmounts", lines.stream().map(FileLine::amount).toList());
            detail.put("fileChannelTxnIds", lines.stream().map(FileLine::channelTxnId).toList());
        }
        if (order == null) {
            detail.put("internalOrder", null);
        } else {
            detail.put("internalStatus", order.status());
            detail.put("internalAmount", order.amount());
            detail.put("internalChannelTxnId", order.channelTxnId());
            detail.put("internalAttributedDay", order.attributedDay().toString());
            if (order.reversed()) {
                notes.add(NOTE_REVERSED);
            }
            if (order.conflict()) {
                notes.add(NOTE_CONFLICT);
            }
            // The txn id and the amount are compared before the status, so the status conflict would
            // otherwise be lost for a FAILED order whose file line also differs in one of them.
            if ("FAILED".equals(order.status())
                    && ("TXN_ID_MISMATCH".equals(type) || "AMOUNT_MISMATCH".equals(type))) {
                notes.add(NOTE_INTERNAL_FAILED);
            }
        }
        return new Outcome(ref, type, direction, String.join(",", notes), detail);
    }
}
