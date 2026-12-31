package io.topupledger.topup;

import java.time.Instant;

/** A definite terminal result reported by the channel, via callback or via inquiry. */
public record ChannelConfirmation(
        String channel,
        String merchantReference,
        TopupStatus status,
        long amount,
        String channelTxnId,
        Instant channelCompletedAt,
        String source) {}
