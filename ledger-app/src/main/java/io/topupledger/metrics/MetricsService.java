package io.topupledger.metrics;

import io.topupledger.common.DataSourceConfig;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Backlog figures computed from the tables on every call; nothing is cached or counted in memory, so
 * a restart cannot lose or reset them. Read-only. Every age is "injected clock now minus the row's
 * timestamp", never the database's now().
 *
 * <p>"Unsent" means every outbox event that has not reached SENT: PENDING, CLAIMED and
 * NEEDS_MANUAL_REPLAY together. A queue that only watched PENDING would look empty while events sit
 * in the manual replay queue.
 */
@Service
public class MetricsService {

    private final JdbcTemplate ledgerJdbc;
    private final JdbcTemplate reconJdbc;
    private final Clock clock;

    public MetricsService(JdbcTemplate ledgerJdbc, @Qualifier(DataSourceConfig.RECON_JDBC) JdbcTemplate reconJdbc,
                          Clock clock) {
        this.ledgerJdbc = ledgerJdbc;
        this.reconJdbc = reconJdbc;
        this.clock = clock;
    }

    public Map<String, Object> snapshot() {
        Instant now = clock.instant();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("generatedAt", now.toString());
        out.put("outbox", outbox(now));
        out.put("reconciliation", reconciliation(now));
        return out;
    }

    private Map<String, Object> outbox(Instant now) {
        Map<String, Object> row = ledgerJdbc.queryForMap(
                """
                SELECT COUNT(*) FILTER (WHERE status = 'PENDING')             AS pending,
                       COUNT(*) FILTER (WHERE status = 'CLAIMED')             AS claimed,
                       COUNT(*) FILTER (WHERE status = 'NEEDS_MANUAL_REPLAY') AS manual,
                       COUNT(*) FILTER (WHERE status = 'SENT')                AS sent,
                       COUNT(*) FILTER (WHERE status <> 'SENT')               AS unsent,
                       MIN(created_at) FILTER (WHERE status <> 'SENT')        AS oldest_unsent
                  FROM outbox_event
                """);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("outbox_pending_count", row.get("pending"));
        out.put("outbox_claimed_count", row.get("claimed"));
        out.put("outbox_needs_manual_replay_count", row.get("manual"));
        out.put("outbox_unsent_total_count", row.get("unsent"));
        out.put("outbox_oldest_unsent_age_seconds", age(now, row.get("oldest_unsent")));
        out.put("outbox_sent_count", row.get("sent"));
        return out;
    }

    private Map<String, Object> reconciliation(Instant now) {
        // unresolved = the manual line has not ended: neither closed by two people nor by the system.
        // Cases of a superseded batch are not counted: the batch that replaced it has its own judgments.
        List<Map<String, Object>> groups = reconJdbc.queryForList(
                """
                SELECT j.judgment_type, c.case_status, COUNT(*) AS n, MIN(c.opened_at) AS oldest
                  FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id
                  JOIN recon_batch b ON b.id = j.batch_id
                 WHERE c.case_status NOT IN ('RESOLVED_CLOSED', 'SYSTEM_CLOSED')
                   AND b.status = 'ACTIVE'
                 GROUP BY j.judgment_type, c.case_status
                 ORDER BY j.judgment_type, c.case_status
                """);
        long total = 0;
        Object oldest = null;
        List<Map<String, Object>> breakdown = new ArrayList<>();
        for (Map<String, Object> g : groups) {
            long n = ((Number) g.get("n")).longValue();
            total += n;
            Timestamp t = (Timestamp) g.get("oldest");
            if (oldest == null || t.before((Timestamp) oldest)) {
                oldest = t;
            }
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("judgmentType", g.get("judgment_type"));
            item.put("caseStatus", g.get("case_status"));
            item.put("count", n);
            item.put("oldestAgeSeconds", age(now, t));
            breakdown.add(item);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("recon_unresolved_case_count", total);
        out.put("recon_unresolved_case_count_by_judgment_and_status", breakdown);
        out.put("recon_oldest_unresolved_case_age_seconds", age(now, oldest));
        return out;
    }

    /** Whole seconds between the timestamp and now; 0 when there is no such row. */
    private static long age(Instant now, Object timestamp) {
        if (timestamp == null) {
            return 0;
        }
        return Math.max(0, Duration.between(((Timestamp) timestamp).toInstant(), now).getSeconds());
    }
}
