package io.topupledger.reversal;

import java.time.Instant;

public record ReversalView(long reversalId, String reversalReference, long topupId, String merchantReference,
                           long walletId, long amount, String currency, String status, int retryCount,
                           Instant createdAt, Instant succeededAt) {

    public static final String SUCCEEDED = "SUCCEEDED";
    public static final String PENDING_INSUFFICIENT_FUNDS = "PENDING_INSUFFICIENT_FUNDS";
}
