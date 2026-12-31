package io.channelsim;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Component;

/**
 * The channel's settlement files. A file for settlement day D is built from the channel's own
 * records only: every order the channel completed as SUCCEEDED on UTC day D. It never looks at the
 * merchant's ledger.
 *
 * <pre>
 * H|SETTLEMENT|channel|day|revision
 * D|merchant_reference|channel_txn_id|amount|currency|completed_at
 * T|record_count|total_amount          (the manifest)
 * </pre>
 */
@Component
public class SettlementStore {

    /** A known difference to put into a generated file (drill profile only). */
    public record Adjustment(String merchantReference, Long amount, String channelTxnId, Boolean omit,
                             Integer copies) {}

    /** A record for an order the merchant never placed here (drill profile only). */
    public record ExtraRecord(String merchantReference, String channelTxnId, long amount, Instant completedAt,
                              Integer copies) {}

    public record GenerateRequest(List<Adjustment> adjustments, List<ExtraRecord> extraRecords,
                                  Integer manifestCountDelta, Long manifestTotalDelta) {}

    private final SimStore orders;
    private final Clock clock;
    private final Map<String, String> files = new HashMap<>();
    private final Map<String, Integer> revisions = new HashMap<>();
    private final Set<String> ready = new HashSet<>();

    public SettlementStore(SimStore orders, Clock clock) {
        this.orders = orders;
        this.clock = clock;
    }

    private static String key(String channel, LocalDate day) {
        return channel + "|" + day;
    }

    /** Builds (or rebuilds, as a new revision) the file for the day from the channel's records. */
    public synchronized String generate(String channel, LocalDate day, GenerateRequest request) {
        Map<String, Adjustment> adjustments = new HashMap<>();
        if (request != null && request.adjustments() != null) {
            request.adjustments().forEach(a -> adjustments.put(a.merchantReference(), a));
        }
        String currency = "USD";
        List<String> lines = new ArrayList<>();
        long total = 0;
        for (SimOrder o : orders.succeededOn(channel, day)) {
            currency = o.currency;
            Adjustment a = adjustments.get(o.merchantReference);
            if (a != null && Boolean.TRUE.equals(a.omit())) {
                continue;
            }
            long amount = a != null && a.amount() != null ? a.amount() : o.amount;
            String txnId = a != null && a.channelTxnId() != null ? a.channelTxnId() : o.channelTxnId;
            int copies = a != null && a.copies() != null ? a.copies() : 1;
            for (int i = 0; i < copies; i++) {
                lines.add(String.join("|", "D", o.merchantReference, txnId, String.valueOf(amount), o.currency,
                        o.completedAt.toString()));
                total += amount;
            }
        }
        if (request != null && request.extraRecords() != null) {
            for (ExtraRecord e : request.extraRecords()) {
                int copies = e.copies() == null ? 1 : e.copies();
                for (int i = 0; i < copies; i++) {
                    lines.add(String.join("|", "D", e.merchantReference(), e.channelTxnId(),
                            String.valueOf(e.amount()), currency, e.completedAt().toString()));
                    total += e.amount();
                }
            }
        }
        int revision = revisions.merge(key(channel, day), 1, Integer::sum);
        int count = lines.size() + (request == null || request.manifestCountDelta() == null
                ? 0 : request.manifestCountDelta());
        total += request == null || request.manifestTotalDelta() == null ? 0 : request.manifestTotalDelta();
        StringBuilder file = new StringBuilder();
        file.append("H|SETTLEMENT|").append(channel).append('|').append(day).append('|').append(revision).append('\n');
        lines.forEach(l -> file.append(l).append('\n'));
        file.append("T|").append(count).append('|').append(total).append('\n');
        files.put(key(channel, day), file.toString());
        return file.toString();
    }

    /**
     * The latest file for the day. With {@code regenerate} (no scenario control) the file is rebuilt
     * from the channel's current records; a new revision is issued only when the records changed.
     */
    public synchronized String file(String channel, LocalDate day, boolean regenerate) {
        String existing = files.get(key(channel, day));
        if (!regenerate) {
            return existing;
        }
        int revision = revisions.getOrDefault(key(channel, day), 0);
        String fresh = generate(channel, day, null);
        if (existing != null && body(existing).equals(body(fresh))) {
            files.put(key(channel, day), existing);
            revisions.put(key(channel, day), revision);
            return existing;
        }
        return fresh;
    }

    private static String body(String file) {
        return file.substring(file.indexOf('\n') + 1);
    }

    public synchronized void markReady(String channel, LocalDate day) {
        ready.add(key(channel, day));
    }

    /** The channel's explicit "all files for day D are complete" marker. */
    public synchronized boolean isReady(String channel, LocalDate day, boolean autoReadyAfterDayEnd) {
        if (ready.contains(key(channel, day))) {
            return true;
        }
        Instant dayEnd = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
        return autoReadyAfterDayEnd && !clock.instant().isBefore(dayEnd);
    }
}
