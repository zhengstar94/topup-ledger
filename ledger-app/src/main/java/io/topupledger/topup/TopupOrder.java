package io.topupledger.topup;

import java.time.Instant;

public record TopupOrder(
        long topupId,
        String clientId,
        long walletId,
        String channel,
        String merchantReference,
        long amount,
        String currency,
        TopupStatus status,
        String channelTxnId,
        Instant channelCompletedAt,
        Instant confirmationReceivedAt,
        boolean needsInquiry,
        String lastSubmitResult,
        Instant lastInquiryAt,
        String lastInquiryResult,
        int resendCount,
        boolean needsManualHandling,
        Instant createdAt) {}
