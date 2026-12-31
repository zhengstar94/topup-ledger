package io.channelsim;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** The channel's own record of one accepted order. Guarded by the owning {@link SimStore}. */
public class SimOrder {

    public final String channel;
    public final String merchantReference;
    public final long amount;
    public final String currency;
    public final String callbackUrl;
    public final String channelTxnId;
    public final Instant acceptedAt;
    public String state = "ACCEPTED";
    public Instant completedAt;
    public int duplicateSubmits;

    SimOrder(String channel, String merchantReference, long amount, String currency, String callbackUrl,
             String channelTxnId, Instant acceptedAt) {
        this.channel = channel;
        this.merchantReference = merchantReference;
        this.amount = amount;
        this.currency = currency;
        this.callbackUrl = callbackUrl;
        this.channelTxnId = channelTxnId;
        this.acceptedAt = acceptedAt;
    }

    public boolean terminal() {
        return "SUCCEEDED".equals(state) || "FAILED".equals(state);
    }

    public Map<String, Object> view() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("channel", channel);
        m.put("merchantReference", merchantReference);
        m.put("state", state);
        m.put("amount", amount);
        m.put("currency", currency);
        m.put("channelTxnId", channelTxnId);
        m.put("acceptedAt", acceptedAt.toString());
        m.put("completedAt", completedAt == null ? null : completedAt.toString());
        m.put("duplicateSubmits", duplicateSubmits);
        return m;
    }
}
