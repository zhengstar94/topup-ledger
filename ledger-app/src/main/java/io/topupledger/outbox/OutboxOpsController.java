package io.topupledger.outbox;

import io.topupledger.common.ApiException;
import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operator view of the outbox and the controlled replay of events that ran out of automatic attempts. */
@RestController
@RequestMapping("/api/ops/outbox")
public class OutboxOpsController {

    public record OutboxEventView(UUID eventId, String eventType, String businessId, long walletId, String status,
                                  int attempts, int replayCount, Instant nextAttemptAt, Instant claimExpiresAt,
                                  String lastError, Instant createdAt, Instant sentAt) {}

    public static final RowMapper<OutboxEventView> MAPPER = (rs, i) -> new OutboxEventView(
            rs.getObject("event_id", UUID.class), rs.getString("event_type"), rs.getString("business_id"),
            rs.getLong("wallet_id"), rs.getString("status"), rs.getInt("attempts"), rs.getInt("replay_count"),
            Times.instant(rs, "next_attempt_at"), Times.instant(rs, "claim_expires_at"),
            rs.getString("last_error"), Times.instant(rs, "created_at"), Times.instant(rs, "sent_at"));

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public OutboxOpsController(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    /** Lists outbox events, newest first (at most 200). Use status=NEEDS_MANUAL_REPLAY for the replay queue. */
    @GetMapping
    public List<OutboxEventView> list(@RequestParam(required = false) String status,
                                      @RequestParam(required = false) String businessId) {
        StringBuilder sql = new StringBuilder("SELECT * FROM outbox_event WHERE TRUE");
        List<Object> args = new ArrayList<>();
        if (status != null) {
            sql.append(" AND status = ?");
            args.add(status);
        }
        if (businessId != null) {
            sql.append(" AND business_id = ?");
            args.add(businessId);
        }
        sql.append(" ORDER BY id DESC LIMIT 200");
        return jdbc.query(sql.toString(), MAPPER, args.toArray());
    }

    /**
     * Puts a NEEDS_MANUAL_REPLAY event back in the queue with a fresh attempt budget. The event keeps
     * its event_id, so a consumer that already applied it ignores the replayed copy.
     */
    @PostMapping("/{eventId}/replay")
    public OutboxEventView replay(@PathVariable UUID eventId) {
        int updated = jdbc.update(
                """
                UPDATE outbox_event
                   SET status = 'PENDING', attempts = 0, replay_count = replay_count + 1, next_attempt_at = ?
                 WHERE event_id = ? AND status = 'NEEDS_MANUAL_REPLAY'
                """,
                Times.odt(clock.instant()), eventId);
        List<OutboxEventView> rows = jdbc.query("SELECT * FROM outbox_event WHERE event_id = ?", MAPPER, eventId);
        if (rows.isEmpty()) {
            throw ApiException.notFound("EVENT_NOT_FOUND", "Outbox event not found");
        }
        if (updated == 0) {
            throw ApiException.conflict("EVENT_NOT_REPLAYABLE",
                    "Only NEEDS_MANUAL_REPLAY events can be replayed; this one is " + rows.get(0).status());
        }
        return rows.get(0);
    }
}
