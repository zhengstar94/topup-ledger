package io.topupledger.topup;

import java.time.Instant;

public record TopupView(
        long topupId,
        String merchantReference,
        long walletId,
        String channel,
        long amount,
        String currency,
        String status,
        String channelTxnId,
        Instant channelCompletedAt,
        Instant confirmationReceivedAt,
        boolean needsInquiry,
        String lastSubmitResult,
        Instant lastInquiryAt,
        String lastInquiryResult,
        int resendCount,
        boolean needsManualHandling,
        Instant createdAt) {

    public static TopupView of(TopupOrder o) {
        return new TopupView(o.topupId(), o.merchantReference(), o.walletId(), o.channel(), o.amount(),
                o.currency(), o.status().name(), o.channelTxnId(), o.channelCompletedAt(),
                o.confirmationReceivedAt(), o.needsInquiry(), o.lastSubmitResult(), o.lastInquiryAt(),
                o.lastInquiryResult(), o.resendCount(), o.needsManualHandling(), o.createdAt());
    }
}
