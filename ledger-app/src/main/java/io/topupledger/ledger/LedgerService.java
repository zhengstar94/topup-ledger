package io.topupledger.ledger;

import io.topupledger.common.Times;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Append-only double-entry postings. Every method must run inside the caller's transaction so the
 * entries, the balance column and the business state change commit or roll back together.
 */
@Service
public class LedgerService {

    public enum Direction { DEBIT, CREDIT }

    public record Line(long accountId, Direction direction, long amount) {}

    private final JdbcTemplate jdbc;
    private final WalletRepository wallets;
    private final Clock clock;

    public LedgerService(JdbcTemplate jdbc, WalletRepository wallets, Clock clock) {
        this.jdbc = jdbc;
        this.wallets = wallets;
        this.clock = clock;
    }

    /** Top-up success: debit channel clearing (asset), credit customer wallet (liability). */
    @Transactional(propagation = Propagation.MANDATORY)
    public long postTopup(String merchantReference, String channel, long walletId, long amount, String currency) {
        long clearing = clearingAccount(channel, currency);
        wallets.lockInOrder(walletId);
        long txId = post("TOPUP", merchantReference, null, currency, List.of(
                new Line(clearing, Direction.DEBIT, amount),
                new Line(walletId, Direction.CREDIT, amount)));
        wallets.applyDelta(walletId, amount);
        return txId;
    }

    /** Full reversal: debit customer wallet, credit channel clearing, referencing the original top-up. */
    @Transactional(propagation = Propagation.MANDATORY)
    public long postReversal(String reversalReference, String originMerchantReference, String channel,
                             long walletId, long amount, String currency) {
        long clearing = clearingAccount(channel, currency);
        long txId = post("REVERSAL", reversalReference, originMerchantReference, currency, List.of(
                new Line(walletId, Direction.DEBIT, amount),
                new Line(clearing, Direction.CREDIT, amount)));
        wallets.applyDelta(walletId, -amount);
        return txId;
    }

    /** Transfer entries only: debit the source wallet, credit the destination wallet. */
    @Transactional(propagation = Propagation.MANDATORY)
    public long postTransfer(String transferReference, long fromWalletId, long toWalletId, long amount,
                             String currency) {
        return post("TRANSFER", transferReference, null, currency, List.of(
                new Line(fromWalletId, Direction.DEBIT, amount),
                new Line(toWalletId, Direction.CREDIT, amount)));
    }

    /** One clearing account per channel, created on first use. */
    @Transactional(propagation = Propagation.MANDATORY)
    public long clearingAccount(String channel, String currency) {
        jdbc.update(
                """
                INSERT INTO account (type, channel, currency, created_at) VALUES ('CHANNEL_CLEARING', ?, ?, ?)
                ON CONFLICT (channel) WHERE type = 'CHANNEL_CLEARING' DO NOTHING
                """,
                channel, currency, Times.odt(clock.instant()));
        return jdbc.queryForObject(
                "SELECT id FROM account WHERE type = 'CHANNEL_CLEARING' AND channel = ?", Long.class, channel);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public long post(String type, String businessId, String originBusinessId, String currency, List<Line> lines) {
        long debit = lines.stream().filter(l -> l.direction() == Direction.DEBIT).mapToLong(Line::amount).sum();
        long credit = lines.stream().filter(l -> l.direction() == Direction.CREDIT).mapToLong(Line::amount).sum();
        if (debit != credit || debit <= 0) {
            throw new IllegalArgumentException("Unbalanced ledger transaction for " + businessId);
        }
        Instant now = clock.instant();
        // The UNIQUE (type, business_id) constraint makes a second posting of the same operation fail.
        Long txId = jdbc.queryForObject(
                "INSERT INTO ledger_transaction (type, business_id, origin_business_id, created_at) "
                        + "VALUES (?, ?, ?, ?) RETURNING id",
                Long.class, type, businessId, originBusinessId, Times.odt(now));
        int lineNo = 1;
        for (Line line : lines) {
            jdbc.update(
                    "INSERT INTO ledger_entry (transaction_id, line_no, account_id, direction, amount, currency, "
                            + "business_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    txId, lineNo++, line.accountId(), line.direction().name(), line.amount(), currency,
                    businessId, Times.odt(now));
        }
        return txId;
    }
}
