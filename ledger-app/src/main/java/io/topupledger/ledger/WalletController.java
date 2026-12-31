package io.topupledger.ledger;

import io.topupledger.common.ApiException;
import io.topupledger.common.ClientIds;
import io.topupledger.common.LedgerProperties;
import io.topupledger.common.Times;
import java.time.Instant;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/wallets")
public class WalletController {

    public record WalletView(long walletId, String currency, long balance, Instant createdAt) {
        static WalletView of(Wallet w) {
            return new WalletView(w.walletId(), w.currency(), w.balance(), w.createdAt());
        }
    }

    public record EntryView(long entryId, long transactionId, String transactionType, String businessId,
                            String originBusinessId, String direction, long amount, String currency,
                            Instant createdAt) {}

    private final WalletRepository wallets;
    private final JdbcTemplate jdbc;
    private final LedgerProperties properties;

    public WalletController(WalletRepository wallets, JdbcTemplate jdbc, LedgerProperties properties) {
        this.wallets = wallets;
        this.jdbc = jdbc;
        this.properties = properties;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Transactional
    public WalletView create(@RequestHeader(ClientIds.HEADER) String clientId) {
        return WalletView.of(wallets.create(ClientIds.require(clientId), properties.currency()));
    }

    @GetMapping("/{walletId}")
    public WalletView get(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long walletId) {
        return WalletView.of(owned(clientId, walletId));
    }

    @GetMapping("/{walletId}/entries")
    public List<EntryView> entries(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long walletId) {
        owned(clientId, walletId);
        return jdbc.query(
                """
                SELECT e.id, e.transaction_id, t.type, e.business_id, t.origin_business_id, e.direction, e.amount,
                       e.currency, e.created_at
                  FROM ledger_entry e JOIN ledger_transaction t ON t.id = e.transaction_id
                 WHERE e.account_id = ? ORDER BY e.id
                """,
                (rs, i) -> new EntryView(rs.getLong("id"), rs.getLong("transaction_id"), rs.getString("type"),
                        rs.getString("business_id"), rs.getString("origin_business_id"), rs.getString("direction"),
                        rs.getLong("amount"), rs.getString("currency"), Times.instant(rs, "created_at")),
                walletId);
    }

    private Wallet owned(String clientId, long walletId) {
        String client = ClientIds.require(clientId);
        return wallets.find(walletId)
                .filter(w -> w.clientId().equals(client))
                .orElseThrow(() -> ApiException.notFound("WALLET_NOT_FOUND", "Wallet not found"));
    }
}
