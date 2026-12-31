package io.topupledger.reversal;

import io.topupledger.common.ApiException;
import io.topupledger.common.Times;
import io.topupledger.idempotency.IdempotencyService;
import io.topupledger.idempotency.IdempotencyService.StoredResponse;
import io.topupledger.ledger.LedgerService;
import io.topupledger.ledger.Wallet;
import io.topupledger.ledger.WalletRepository;
import io.topupledger.outbox.OutboxWriter;
import io.topupledger.topup.ExceptionRecorder;
import io.topupledger.topup.TopupOrder;
import io.topupledger.topup.TopupRepository;
import io.topupledger.topup.TopupStatus;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Full reversal of a SUCCEEDED top-up. It is an internal correction, not a channel refund or a
 * chargeback. Lock order is always: top-up order row, then reversal order row, then wallet row.
 */
@Service
public class ReversalService {

    private static final Logger log = LoggerFactory.getLogger(ReversalService.class);

    private static final RowMapper<ReversalView> MAPPER = (rs, i) -> new ReversalView(
            rs.getLong("id"), rs.getString("reversal_reference"), rs.getLong("topup_id"),
            rs.getString("merchant_reference"), rs.getLong("wallet_id"), rs.getLong("amount"),
            rs.getString("currency"), rs.getString("status"), rs.getInt("retry_count"),
            Times.instant(rs, "created_at"), Times.instant(rs, "succeeded_at"));

    private final JdbcTemplate jdbc;
    private final IdempotencyService idempotency;
    private final TopupRepository topups;
    private final WalletRepository wallets;
    private final LedgerService ledger;
    private final OutboxWriter outbox;
    private final ExceptionRecorder exceptions;
    private final Clock clock;
    private final TransactionTemplate tx;

    public ReversalService(JdbcTemplate jdbc, IdempotencyService idempotency, TopupRepository topups,
                           WalletRepository wallets, LedgerService ledger, OutboxWriter outbox,
                           ExceptionRecorder exceptions, Clock clock,
                           PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.idempotency = idempotency;
        this.topups = topups;
        this.wallets = wallets;
        this.ledger = ledger;
        this.outbox = outbox;
        this.exceptions = exceptions;
        this.clock = clock;
        this.tx = new TransactionTemplate(txManager);
    }

    public StoredResponse create(String clientId, String idempotencyKey, long topupId) {
        return idempotency.execute(clientId, idempotencyKey, "REVERSAL", String.valueOf(topupId), ctx -> {
            tx.executeWithoutResult(st -> {
                TopupOrder topup = topups.lock(topupId).filter(o -> o.clientId().equals(clientId))
                        .orElseThrow(() -> ApiException.notFound("TOPUP_NOT_FOUND", "Top-up not found"));
                if (topup.status() != TopupStatus.SUCCEEDED) {
                    throw ApiException.unprocessable("TOPUP_NOT_REVERSIBLE",
                            "Only a SUCCEEDED top-up can be reversed; this one is " + topup.status());
                }
                Optional<ReversalView> existing = jdbc.query(
                        "SELECT * FROM reversal_order WHERE topup_id = ?", MAPPER, topupId).stream().findFirst();
                if (existing.isPresent()) {
                    throw ApiException.conflict("REVERSAL_ALREADY_EXISTS",
                            "Top-up " + topupId + " already has reversal " + existing.get().reversalId()
                                    + " (" + existing.get().status() + ")");
                }
                Instant now = clock.instant();
                Long id = jdbc.queryForObject(
                        """
                        INSERT INTO reversal_order (reversal_reference, topup_id, merchant_reference, wallet_id,
                            amount, currency, status, client_id, idempotency_key, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, 'PENDING_INSUFFICIENT_FUNDS', ?, ?, ?, ?) RETURNING id
                        """,
                        Long.class, "RV-" + UUID.randomUUID(), topupId, topup.merchantReference(),
                        topup.walletId(), topup.amount(), topup.currency(), clientId, idempotencyKey,
                        Times.odt(now), Times.odt(now));
                ctx.complete(201, attempt(id, topup, false));
            });
            return ctx.response();
        });
    }

    /**
     * Operator-triggered retry. Idempotent: a SUCCEEDED reversal is returned unchanged; a pending one
     * is re-checked under lock and either posted exactly once or left pending.
     */
    public ReversalView retry(long reversalId) {
        return tx.execute(st -> {
            ReversalView current = find(reversalId)
                    .orElseThrow(() -> ApiException.notFound("REVERSAL_NOT_FOUND", "Reversal not found"));
            TopupOrder topup = topups.lock(current.topupId()).orElseThrow();
            return attempt(reversalId, topup, true);
        });
    }

    public Optional<ReversalView> find(long reversalId) {
        return jdbc.query("SELECT * FROM reversal_order WHERE id = ?", MAPPER, reversalId).stream().findFirst();
    }

    public ReversalView get(String clientId, long reversalId) {
        return jdbc.query("SELECT * FROM reversal_order WHERE id = ? AND client_id = ?", MAPPER, reversalId,
                clientId).stream().findFirst()
                .orElseThrow(() -> ApiException.notFound("REVERSAL_NOT_FOUND", "Reversal not found"));
    }

    /** Caller holds the top-up row lock and an open transaction. */
    private ReversalView attempt(long reversalId, TopupOrder topup, boolean isRetry) {
        ReversalView reversal = jdbc.queryForObject("SELECT * FROM reversal_order WHERE id = ? FOR UPDATE", MAPPER,
                reversalId);
        if (ReversalView.SUCCEEDED.equals(reversal.status())) {
            return reversal;
        }
        Wallet wallet = wallets.lockInOrder(reversal.walletId()).get(0);
        Instant now = clock.instant();
        if (wallet.balance() < reversal.amount()) {
            // Never deduct partially, never go negative, never mark success: park the order.
            jdbc.update("UPDATE reversal_order SET retry_count = retry_count + ?, updated_at = ? WHERE id = ?",
                    isRetry ? 1 : 0, Times.odt(now), reversalId);
            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("reversalId", reversalId);
            detail.put("topupMerchantReference", reversal.merchantReference());
            detail.put("requiredAmount", reversal.amount());
            detail.put("availableBalanceWhenFirstSeen", wallet.balance());
            // Same fingerprint on every retry: the anomaly is recorded once.
            exceptions.record(ExceptionRecorder.REVERSAL_INSUFFICIENT_FUNDS, reversal.reversalReference(),
                    topup.channel(), "INSUFFICIENT_FUNDS", detail);
            log.info("Reversal {} stays PENDING_INSUFFICIENT_FUNDS (balance {} < {})", reversal.reversalReference(),
                    wallet.balance(), reversal.amount());
            return find(reversalId).orElseThrow();
        }
        ledger.postReversal(reversal.reversalReference(), reversal.merchantReference(), topup.channel(),
                reversal.walletId(), reversal.amount(), reversal.currency());
        jdbc.update("UPDATE reversal_order SET status = 'SUCCEEDED', succeeded_at = ?, updated_at = ?, "
                + "retry_count = retry_count + ? WHERE id = ?", Times.odt(now), Times.odt(now), isRetry ? 1 : 0,
                reversalId);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("reversalId", reversalId);
        payload.put("reversalReference", reversal.reversalReference());
        payload.put("merchantReference", reversal.merchantReference());
        payload.put("walletId", reversal.walletId());
        payload.put("amount", reversal.amount());
        payload.put("currency", reversal.currency());
        // The event's business ID is the original top-up's merchant_reference, so one ID traces both.
        outbox.append("TOPUP_REVERSED", reversal.merchantReference(), reversal.walletId(), payload);
        log.info("Reversal {} posted for top-up {}", reversal.reversalReference(), reversal.merchantReference());
        return find(reversalId).orElseThrow();
    }
}
