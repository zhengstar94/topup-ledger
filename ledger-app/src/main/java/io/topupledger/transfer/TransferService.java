package io.topupledger.transfer;

import io.topupledger.common.ApiException;
import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.common.Times;
import io.topupledger.idempotency.IdempotencyService;
import io.topupledger.idempotency.IdempotencyService.StoredResponse;
import io.topupledger.ledger.LedgerService;
import io.topupledger.ledger.Wallet;
import io.topupledger.ledger.WalletRepository;
import io.topupledger.outbox.OutboxWriter;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Wallet-to-wallet transfer inside the ledger, same currency only. */
@Service
public class TransferService {

    private static final RowMapper<TransferView> MAPPER = (rs, i) -> new TransferView(
            rs.getLong("id"), rs.getString("transfer_reference"), rs.getLong("from_wallet_id"),
            rs.getLong("to_wallet_id"), rs.getLong("amount"), rs.getString("currency"), "COMPLETED",
            Times.instant(rs, "created_at"));

    private final JdbcTemplate jdbc;
    private final IdempotencyService idempotency;
    private final WalletRepository wallets;
    private final LedgerService ledger;
    private final OutboxWriter outbox;
    private final FaultInjector faults;
    private final Clock clock;
    private final TransactionTemplate tx;

    public TransferService(JdbcTemplate jdbc, IdempotencyService idempotency, WalletRepository wallets,
                           LedgerService ledger, OutboxWriter outbox, FaultInjector faults, Clock clock,
                           PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.idempotency = idempotency;
        this.wallets = wallets;
        this.ledger = ledger;
        this.outbox = outbox;
        this.faults = faults;
        this.clock = clock;
        this.tx = new TransactionTemplate(txManager);
    }

    public StoredResponse create(String clientId, String idempotencyKey, Long fromWalletId, Long toWalletId,
                                 Long amount) {
        if (fromWalletId == null || toWalletId == null || amount == null) {
            throw ApiException.badRequest("INVALID_REQUEST", "fromWalletId, toWalletId and amount are required");
        }
        if (amount <= 0) {
            throw ApiException.badRequest("INVALID_AMOUNT", "amount must be a positive integer in minor units");
        }
        if (fromWalletId.equals(toWalletId)) {
            throw ApiException.badRequest("SAME_WALLET", "fromWalletId and toWalletId must differ");
        }
        String fingerprint = fromWalletId + "|" + toWalletId + "|" + amount;
        return idempotency.execute(clientId, idempotencyKey, "TRANSFER", fingerprint, ctx -> {
            tx.executeWithoutResult(st -> {
                wallets.find(fromWalletId).filter(w -> w.clientId().equals(clientId))
                        .orElseThrow(() -> ApiException.notFound("WALLET_NOT_FOUND", "Source wallet not found"));
                wallets.find(toWalletId)
                        .orElseThrow(() -> ApiException.notFound("WALLET_NOT_FOUND", "Destination wallet not found"));

                // Both wallet rows are locked in ascending account id order before any balance is read.
                List<Wallet> locked = wallets.lockInOrder(fromWalletId, toWalletId);
                Wallet from = locked.stream().filter(w -> w.walletId() == fromWalletId).findFirst().orElseThrow();
                Wallet to = locked.stream().filter(w -> w.walletId() == toWalletId).findFirst().orElseThrow();
                if (!from.currency().equals(to.currency())) {
                    throw ApiException.unprocessable("CURRENCY_MISMATCH", "Wallets must have the same currency");
                }
                if (from.balance() < amount) {
                    throw ApiException.unprocessable("INSUFFICIENT_FUNDS",
                            "Available balance " + from.balance() + " is less than " + amount);
                }
                String reference = "TR-" + UUID.randomUUID();
                Long id = jdbc.queryForObject(
                        """
                        INSERT INTO transfer_order (transfer_reference, client_id, idempotency_key, from_wallet_id,
                            to_wallet_id, amount, currency, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id
                        """,
                        Long.class, reference, clientId, idempotencyKey, fromWalletId, toWalletId, amount,
                        from.currency(), Times.odt(clock.instant()));
                ledger.postTransfer(reference, fromWalletId, toWalletId, amount, from.currency());
                wallets.applyDelta(fromWalletId, -amount);
                faults.hit(FaultPoints.TRANSFER_WRITING_SECOND_WALLET);
                wallets.applyDelta(toWalletId, amount);

                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("transferId", id);
                payload.put("transferReference", reference);
                payload.put("fromWalletId", fromWalletId);
                payload.put("toWalletId", toWalletId);
                payload.put("amount", amount);
                payload.put("currency", from.currency());
                // One event per affected wallet, so each wallet's feed gets its own line.
                outbox.append("TRANSFER_OUT", reference, fromWalletId, payload);
                outbox.append("TRANSFER_IN", reference, toWalletId, payload);
                ctx.complete(201, jdbc.queryForObject("SELECT * FROM transfer_order WHERE id = ?", MAPPER, id));
            });
            return ctx.response();
        });
    }

    public TransferView get(String clientId, long transferId) {
        return jdbc.query("SELECT * FROM transfer_order WHERE id = ? AND client_id = ?", MAPPER, transferId,
                clientId).stream().findFirst()
                .orElseThrow(() -> ApiException.notFound("TRANSFER_NOT_FOUND", "Transfer not found"));
    }
}
