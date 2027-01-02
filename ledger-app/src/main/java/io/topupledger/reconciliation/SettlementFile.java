package io.topupledger.reconciliation;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Parsed settlement file: header, data lines, manifest trailer.
 *
 * <pre>
 * H|SETTLEMENT|channel|day|revision
 * D|merchant_reference|channel_txn_id|amount|currency|completed_at
 * T|record_count|total_amount
 * </pre>
 */
public record SettlementFile(String revision, Long manifestCount, Long manifestTotal, List<Line> lines,
                             String rejectReason) {

    public record Line(int lineNo, String merchantReference, String channelTxnId, long amount, String currency,
                       Instant completedAt, String raw) {}

    public long actualTotal() {
        return lines.stream().mapToLong(Line::amount).sum();
    }

    /** Parses and validates the whole file. Any problem rejects the whole file. */
    public static SettlementFile parse(String content, String expectedChannel, LocalDate expectedDay) {
        List<Line> lines = new ArrayList<>();
        String revision = null;
        Long manifestCount = null;
        Long manifestTotal = null;
        String problem = null;
        String[] rows = content.split("\\R");
        try {
            if (rows.length < 2) {
                throw new IllegalArgumentException("file needs a header and a manifest line");
            }
            String[] header = rows[0].split("\\|", -1);
            if (header.length != 5 || !"H".equals(header[0]) || !"SETTLEMENT".equals(header[1])) {
                throw new IllegalArgumentException("malformed header line");
            }
            if (!header[2].equals(expectedChannel) || !header[3].equals(expectedDay.toString())) {
                throw new IllegalArgumentException("header is for " + header[2] + " " + header[3] + ", expected "
                        + expectedChannel + " " + expectedDay);
            }
            revision = header[4];
            String[] trailer = rows[rows.length - 1].split("\\|", -1);
            if (trailer.length != 3 || !"T".equals(trailer[0])) {
                throw new IllegalArgumentException("malformed manifest line");
            }
            manifestCount = Long.parseLong(trailer[1]);
            manifestTotal = Long.parseLong(trailer[2]);
            long total = 0L;
            for (int i = 1; i < rows.length - 1; i++) {
                String[] f = rows[i].split("\\|", -1);
                if (f.length != 6 || !"D".equals(f[0]) || f[1].isBlank()) {
                    throw new IllegalArgumentException("malformed data line " + (i + 1));
                }
                long amount = Long.parseLong(f[3]);
                if (amount <= 0) {
                    throw new IllegalArgumentException("non-positive amount on line " + (i + 1) + ": " + amount);
                }
                total = Math.addExact(total, amount);
                lines.add(new Line(i + 1, f[1], f[2], amount, f[4], Instant.parse(f[5]), rows[i]));
            }
            if (manifestCount != lines.size()) {
                problem = "MANIFEST_COUNT_MISMATCH: manifest says " + manifestCount + " records, file has "
                        + lines.size();
            } else if (manifestTotal != total) {
                problem = "MANIFEST_TOTAL_MISMATCH: manifest says " + manifestTotal + ", records add up to " + total;
            }
        } catch (RuntimeException e) {
            problem = "MALFORMED_FILE: " + e.getMessage();
        }
        return new SettlementFile(revision, manifestCount, manifestTotal, lines, problem);
    }
}
