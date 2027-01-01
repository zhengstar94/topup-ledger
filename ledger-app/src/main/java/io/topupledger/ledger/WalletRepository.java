package io.topupledger.ledger;

import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class WalletRepository {

    private static final RowMapper<Wallet> MAPPER = (rs, i) -> new Wallet(
            rs.getLong("account_id"), rs.getString("client_id"), rs.getString("currency"),
            rs.getLong("balance"), Times.instant(rs, "created_at"));

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public WalletRepository(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    public Wallet create(String clientId, String currency) {
        Instant now = clock.instant();
        Long accountId = jdbc.queryForObject(
                "INSERT INTO account (type, currency, created_at) VALUES ('CUSTOMER_WALLET', ?, ?) RETURNING id",
                Long.class, currency, Times.odt(now));
        jdbc.update("INSERT INTO wallet (account_id, client_id, currency, balance, created_at, updated_at) "
                + "VALUES (?, ?, ?, 0, ?, ?)", accountId, clientId, currency, Times.odt(now), Times.odt(now));
        return find(accountId).orElseThrow();
    }

    public Optional<Wallet> find(long walletId) {
        return jdbc.query("SELECT * FROM wallet WHERE account_id = ?", MAPPER, walletId).stream().findFirst();
    }

    /**
     * Row-locks the given wallets one by one in ascending account id order. Every code path that
     * locks more than one wallet goes through here, so lock order is globally consistent.
     * Uses {@code FOR NO KEY UPDATE}: still serializes balance updates, and does not conflict with
     * foreign-key {@code FOR KEY SHARE} (avoids the lock-upgrade deadlock with concurrent inserts
     * that reference the wallet row).
     */
    public List<Wallet> lockInOrder(long... walletIds) {
        TreeSet<Long> ordered = new TreeSet<>();
        for (long id : walletIds) {
            ordered.add(id);
        }
        List<Wallet> locked = new ArrayList<>();
        for (Long id : ordered) {
            locked.add(jdbc.query("SELECT * FROM wallet WHERE account_id = ? FOR NO KEY UPDATE", MAPPER, id)
                    .stream()
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("Wallet not found: " + id)));
        }
        return locked;
    }

    /** Applies a signed delta to the balance column; the caller must hold the row lock. */
    public void applyDelta(long walletId, long delta) {
        jdbc.update("UPDATE wallet SET balance = balance + ?, updated_at = ? WHERE account_id = ?",
                delta, Times.odt(clock.instant()), walletId);
    }
}
