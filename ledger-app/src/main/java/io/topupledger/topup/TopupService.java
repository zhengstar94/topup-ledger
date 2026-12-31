package io.topupledger.topup;

import io.topupledger.common.ApiException;
import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.common.LedgerProperties;
import io.topupledger.idempotency.IdempotencyService;
import io.topupledger.idempotency.IdempotencyService.StoredResponse;
import io.topupledger.ledger.WalletRepository;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class TopupService {

    private static final Logger log = LoggerFactory.getLogger(TopupService.class);
    private static final Pattern CHANNEL = Pattern.compile("[A-Z0-9][A-Z0-9_-]{0,39}");

    private final IdempotencyService idempotency;
    private final TopupRepository orders;
    private final WalletRepository wallets;
    private final ChannelClient channel;
    private final FaultInjector faults;
    private final LedgerProperties properties;
    private final TransactionTemplate tx;

    public TopupService(IdempotencyService idempotency, TopupRepository orders, WalletRepository wallets,
                        ChannelClient channel, FaultInjector faults, LedgerProperties properties,
                        PlatformTransactionManager txManager) {
        this.idempotency = idempotency;
        this.orders = orders;
        this.wallets = wallets;
        this.channel = channel;
        this.faults = faults;
        this.properties = properties;
        this.tx = new TransactionTemplate(txManager);
    }

    public StoredResponse create(String clientId, String idempotencyKey, Long walletId, Long amount,
                                 String channelCode) {
        if (walletId == null || amount == null || channelCode == null) {
            throw ApiException.badRequest("INVALID_REQUEST", "walletId, amount and channel are required");
        }
        if (amount <= 0) {
            throw ApiException.badRequest("INVALID_AMOUNT", "amount must be a positive integer in minor units");
        }
        if (!CHANNEL.matcher(channelCode).matches()) {
            throw ApiException.badRequest("INVALID_CHANNEL", "channel must match " + CHANNEL.pattern());
        }
        String fingerprint = walletId + "|" + amount + "|" + channelCode;

        return idempotency.execute(clientId, idempotencyKey, "TOPUP", fingerprint, ctx -> {
            // 1. Persist the PENDING order (and the idempotent answer) in one local transaction.
            TopupOrder order = tx.execute(st -> {
                wallets.find(walletId).filter(w -> w.clientId().equals(clientId))
                        .orElseThrow(() -> ApiException.notFound("WALLET_NOT_FOUND", "Wallet not found"));
                TopupOrder created = orders.insertPending(clientId, idempotencyKey, walletId, channelCode,
                        "TP-" + UUID.randomUUID(), amount, properties.currency());
                ctx.complete(201, TopupView.of(created));
                return created;
            });
            StoredResponse response = ctx.response();
            faults.hit(FaultPoints.TOPUP_AFTER_ORDER_PERSISTED);
            // 2. Only after the commit, and outside any transaction, call the channel.
            submit(order);
            return response;
        });
    }

    /** Initial placement or controlled resend with the original merchant_reference. */
    public void submit(TopupOrder order) {
        ChannelClient.SubmitResult result = channel.submit(order);
        boolean accepted = result.outcome() == ChannelClient.SubmitOutcome.ACCEPTED;
        // No answer is not a failure: the order stays PENDING and is flagged for inquiry.
        orders.recordSubmit(order.topupId(), result.detail(), accepted, result.channelTxnId());
        log.info("Channel submit ref={} outcome={} detail={}", order.merchantReference(), result.outcome(),
                result.detail());
    }

    public TopupOrder get(String clientId, long topupId) {
        return orders.find(topupId).filter(o -> o.clientId().equals(clientId))
                .orElseThrow(() -> ApiException.notFound("TOPUP_NOT_FOUND", "Top-up not found"));
    }
}
