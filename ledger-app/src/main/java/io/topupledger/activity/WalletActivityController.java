package io.topupledger.activity;

import io.topupledger.common.ApiException;
import io.topupledger.common.ClientIds;
import io.topupledger.common.Times;
import io.topupledger.ledger.WalletRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class WalletActivityController {

    public record ActivityView(UUID eventId, long eventSeq, long walletId, String eventType, String businessId,
                               long amountDelta, String currency, Instant occurredAt, Instant recordedAt) {}

    public static final RowMapper<ActivityView> MAPPER = (rs, i) -> new ActivityView(
            rs.getObject("event_id", UUID.class), rs.getLong("event_seq"), rs.getLong("wallet_id"),
            rs.getString("event_type"), rs.getString("business_id"), rs.getLong("amount_delta"),
            rs.getString("currency"), Times.instant(rs, "occurred_at"), Times.instant(rs, "recorded_at"));

    private final JdbcTemplate jdbc;
    private final WalletRepository wallets;

    public WalletActivityController(JdbcTemplate jdbc, WalletRepository wallets) {
        this.jdbc = jdbc;
        this.wallets = wallets;
    }

    /** The feed is ordered by the event's own sequence, not by the order records happened to arrive in. */
    @GetMapping("/api/wallets/{walletId}/activity")
    public List<ActivityView> activity(@RequestHeader(ClientIds.HEADER) String clientId,
                                       @PathVariable long walletId) {
        String client = ClientIds.require(clientId);
        wallets.find(walletId).filter(w -> w.clientId().equals(client))
                .orElseThrow(() -> ApiException.notFound("WALLET_NOT_FOUND", "Wallet not found"));
        return jdbc.query("SELECT * FROM wallet_activity WHERE wallet_id = ? ORDER BY event_seq", MAPPER, walletId);
    }
}
