package io.topupledger.topup;

import io.topupledger.common.LedgerProperties;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Background inquiry for PENDING top-ups. An order leaves PENDING only on a definite terminal
 * answer; "no such order" triggers a bounded, persisted, same-reference resend.
 */
@Component
public class TopupInquiryJob {

    private static final Logger log = LoggerFactory.getLogger(TopupInquiryJob.class);

    private final TopupRepository orders;
    private final ChannelClient channel;
    private final ChannelConfirmationService confirmations;
    private final TopupService topups;
    private final LedgerProperties properties;

    public TopupInquiryJob(TopupRepository orders, ChannelClient channel, ChannelConfirmationService confirmations,
                           TopupService topups, LedgerProperties properties) {
        this.orders = orders;
        this.channel = channel;
        this.confirmations = confirmations;
        this.topups = topups;
        this.properties = properties;
    }

    /** One pass over the orders that are due. @return number of orders inquired. */
    public int runOnce() {
        LedgerProperties.Topup.Inquiry cfg = properties.topup().inquiry();
        List<TopupOrder> due = orders.findDueForInquiry(cfg.unackedInterval(), cfg.ackedInterval(), cfg.batchSize());
        for (TopupOrder order : due) {
            try {
                inquire(order);
            } catch (RuntimeException e) {
                log.error("Inquiry failed for ref={}", order.merchantReference(), e);
            }
        }
        return due.size();
    }

    private void inquire(TopupOrder order) {
        ChannelClient.InquiryResult result = channel.inquire(order.channel(), order.merchantReference());
        switch (result.state()) {
            case ACCEPTED, PROCESSING ->
                    // The channel has the order: keep inquiring, never resend.
                    orders.recordInquiry(order.topupId(), result.state().name(), Boolean.FALSE, result.channelTxnId());
            case SUCCEEDED, FAILED -> {
                orders.recordInquiry(order.topupId(), result.state().name(), null, null);
                confirmations.apply(new ChannelConfirmation(order.channel(), order.merchantReference(),
                        TopupStatus.valueOf(result.state().name()), result.amount(), result.channelTxnId(),
                        result.completedAt(), "INQUIRY"));
            }
            case NOT_FOUND -> {
                orders.recordInquiry(order.topupId(), "NOT_FOUND", Boolean.TRUE, null);
                // The original request may still be in flight. Re-sending is safe only because the
                // channel accepts a (channel, merchant_reference) once; the counter is persisted first.
                if (orders.consumeResend(order.topupId(), properties.topup().maxResends())) {
                    log.info("Channel has no order for ref={}; controlled resend", order.merchantReference());
                    topups.submit(order);
                } else {
                    log.warn("Resends exhausted for ref={}; stays PENDING, needs manual handling",
                            order.merchantReference());
                    orders.markNeedsManualHandling(order.topupId());
                }
            }
            case UNKNOWN ->
                    // Inquiry failed or was inconclusive: stay PENDING and try again next time.
                    orders.recordInquiry(order.topupId(), result.detail(), null, null);
        }
    }
}
