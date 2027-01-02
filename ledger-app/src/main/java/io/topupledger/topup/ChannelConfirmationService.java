package io.topupledger.topup;

import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.ledger.LedgerService;
import io.topupledger.outbox.OutboxWriter;
import io.topupledger.topup.ManualResolutionStore.EvidenceSnapshot;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The only place that moves a top-up out of PENDING. Order state, ledger entries, wallet balance
 * and the outbox event are written in one database transaction.
 */
@Service
public class ChannelConfirmationService {

    private static final Logger log = LoggerFactory.getLogger(ChannelConfirmationService.class);

    public enum Result { APPLIED_SUCCEEDED, APPLIED_FAILED, DUPLICATE_NOOP, CONFLICT_RECORDED, ORDER_NOT_FOUND }

    private final TopupRepository orders;
    private final LedgerService ledger;
    private final OutboxWriter outbox;
    private final ExceptionRecorder exceptions;
    private final FaultInjector faults;
    private final ManualResolutionStore manualResolutions;
    private final TransactionTemplate tx;

    public ChannelConfirmationService(TopupRepository orders, LedgerService ledger, OutboxWriter outbox,
                                      ExceptionRecorder exceptions, FaultInjector faults,
                                      ManualResolutionStore manualResolutions,
                                      PlatformTransactionManager txManager) {
        this.orders = orders;
        this.ledger = ledger;
        this.outbox = outbox;
        this.exceptions = exceptions;
        this.faults = faults;
        this.manualResolutions = manualResolutions;
        this.tx = new TransactionTemplate(txManager);
    }

    public Result apply(ChannelConfirmation c) {
        if (c.status() == TopupStatus.PENDING) {
            throw new IllegalArgumentException("A confirmation must carry a terminal status");
        }
        Result result = tx.execute(st -> {
            Optional<TopupOrder> locked = orders.lockByReference(c.channel(), c.merchantReference());
            if (locked.isEmpty()) {
                return Result.ORDER_NOT_FOUND;
            }
            TopupOrder order = locked.get();
            // Lock order first, then any pending manual-resolution proposal, then wallet (via ledger).
            manualResolutions.lockPendingByTopupId(order.topupId());

            if (order.status() == TopupStatus.PENDING) {
                if (c.amount() != order.amount()) {
                    // First confirmation with a different amount: never post, stay PENDING.
                    recordConflict(order, c, "FIRST_CONFIRMATION_AMOUNT_MISMATCH");
                    return Result.CONFLICT_RECORDED;
                }
                if (order.channelTxnId() != null && c.channelTxnId() != null
                        && !order.channelTxnId().isBlank() && !order.channelTxnId().equals(c.channelTxnId())) {
                    recordConflict(order, c, "FIRST_CONFIRMATION_TXN_ID_CONFLICT");
                    return Result.CONFLICT_RECORDED;
                }
                if (c.status() == TopupStatus.FAILED) {
                    orders.markFailed(order.topupId(), c.channelTxnId(), c.channelCompletedAt());
                    supersedePendingUnlessManual(order, c);
                    return Result.APPLIED_FAILED;
                }
                orders.markSucceeded(order.topupId(), c.channelTxnId(), c.channelCompletedAt());
                ledger.postTopup(order.merchantReference(), order.channel(), order.walletId(), order.amount(),
                        order.currency());
                faults.hit(FaultPoints.TOPUP_CONFIRM_AFTER_LEDGER_BEFORE_OUTBOX);
                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("topupId", order.topupId());
                payload.put("merchantReference", order.merchantReference());
                payload.put("channel", order.channel());
                payload.put("walletId", order.walletId());
                payload.put("amount", order.amount());
                payload.put("currency", order.currency());
                payload.put("channelCompletedAt", String.valueOf(c.channelCompletedAt()));
                outbox.append("TOPUP_SUCCEEDED", order.merchantReference(), order.walletId(), payload);
                faults.hit(FaultPoints.TOPUP_CONFIRM_BEFORE_COMMIT);
                supersedePendingUnlessManual(order, c);
                return Result.APPLIED_SUCCEEDED;
            }

            // Terminal order: the state never changes and no entry is added or undone.
            if (order.status() == c.status() && order.amount() == c.amount()) {
                return Result.DUPLICATE_NOOP;
            }
            recordConflict(order, c, order.status() == c.status()
                    ? "REPEATED_CONFIRMATION_AMOUNT_CHANGED"
                    : "CONTRADICTS_TERMINAL_STATE");
            return Result.CONFLICT_RECORDED;
        });
        log.info("Channel confirmation source={} channel={} ref={} reported={}/{} -> {}", c.source(), c.channel(),
                c.merchantReference(), c.status(), c.amount(), result);
        return result;
    }

    private void supersedePendingUnlessManual(TopupOrder order, ChannelConfirmation c) {
        if ("MANUAL_RESOLUTION".equals(c.source())) {
            return;
        }
        Instant completed = c.channelCompletedAt();
        EvidenceSnapshot snap = new EvidenceSnapshot(
                order.channel(),
                order.merchantReference(),
                order.currency(),
                order.amount(),
                c.status().name(),
                c.channelTxnId(),
                completed,
                completed == null ? null : completed.toString(),
                completed);
        manualResolutions.supersedeByChannel(order.topupId(), snap);
    }

    private void recordConflict(TopupOrder order, ChannelConfirmation c, String reason) {
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("reason", reason);
        detail.put("orderStatus", order.status().name());
        detail.put("orderAmount", order.amount());
        detail.put("reportedStatus", c.status().name());
        detail.put("reportedAmount", c.amount());
        detail.put("reportedChannelTxnId", c.channelTxnId());
        detail.put("reportedCompletedAt", String.valueOf(c.channelCompletedAt()));
        detail.put("source", c.source());
        String fingerprint = c.status().name() + "|" + c.amount();
        exceptions.record(ExceptionRecorder.CHANNEL_CONFLICT, order.merchantReference(), order.channel(),
                fingerprint, detail);
    }
}
