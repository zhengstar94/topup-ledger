package io.topupledger.drills.support;

import io.topupledger.drills.support.Http.Resp;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/** Typed helper over the ledger application's public HTTP API. */
public class LedgerApi {

    private final Http http;

    public LedgerApi(Http http) {
        this.http = http;
    }

    public Http http() {
        return http;
    }

    private static Map<String, String> headers(String clientId, String idempotencyKey) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("X-Client-Id", clientId);
        if (idempotencyKey != null) {
            h.put("Idempotency-Key", idempotencyKey);
        }
        return h;
    }

    public long createWallet(String clientId) {
        Resp r = http.send("POST", "/api/wallets", headers(clientId, null), null);
        if (r.status() != 201) {
            throw new IllegalStateException("createWallet failed: " + r.status() + " " + r.raw());
        }
        return r.body().get("walletId").asLong();
    }

    public long balance(String clientId, long walletId) {
        Resp r = http.send("GET", "/api/wallets/" + walletId, headers(clientId, null), null);
        if (r.status() != 200) {
            throw new IllegalStateException("getWallet failed: " + r.status() + " " + r.raw());
        }
        return r.body().get("balance").asLong();
    }

    public Resp entries(String clientId, long walletId) {
        return http.send("GET", "/api/wallets/" + walletId + "/entries", headers(clientId, null), null);
    }

    private static Map<String, Object> topupBody(long walletId, long amount, String channel) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("walletId", walletId);
        body.put("amount", amount);
        body.put("channel", channel);
        return body;
    }

    public Resp topup(String clientId, String key, long walletId, long amount, String channel) {
        return http.send("POST", "/api/topups", headers(clientId, key), topupBody(walletId, amount, channel));
    }

    public Resp topupWithClientTimeout(String clientId, String key, long walletId, long amount, String channel,
                                       Duration timeout) throws IOException {
        return http.sendWithTimeout("POST", "/api/topups", headers(clientId, key),
                topupBody(walletId, amount, channel), timeout);
    }

    public Resp getTopup(String clientId, long topupId) {
        return http.send("GET", "/api/topups/" + topupId, headers(clientId, null), null);
    }

    public Resp get(String clientId, String path) {
        return http.send("GET", path, headers(clientId, null), null);
    }

    public Resp post(String clientId, String key, String path, Object body) {
        Map<String, String> h = headers(clientId, key);
        if (path != null && path.startsWith("/api/ops/")) {
            h.put("Authorization", DrillConfig.opsBearer("operator-a"));
        }
        return http.send("POST", path, h, body);
    }
}
