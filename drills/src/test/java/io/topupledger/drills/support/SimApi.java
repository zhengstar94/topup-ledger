package io.topupledger.drills.support;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.support.Http.Resp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Helper over the simulated channel's scenario-control HTTP endpoints (drill profile only). */
public class SimApi {

    private final Http http;

    public SimApi(Http http) {
        this.http = http;
    }

    public Http http() {
        return http;
    }

    public void scenario(String channel, List<String> submit, String defaultSubmit, String inquiry) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("submit", submit);
        body.put("defaultSubmit", defaultSubmit);
        body.put("inquiry", inquiry);
        expectOk(http.send("PUT", "/sim/control/channels/" + channel + "/scenario", null, body));
    }

    public void release(String channel) {
        expectOk(http.send("POST", "/sim/control/channels/" + channel + "/release", null, null));
    }

    /** Makes the channel reach a terminal state for the order (no callback is sent). */
    public void complete(String channel, String ref, String status, Instant completedAt) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("merchantReference", ref);
        body.put("status", status);
        body.put("completedAt", completedAt == null ? null : completedAt.toString());
        expectOk(http.send("POST", "/sim/control/orders/complete", null, body));
    }

    /** Sends the channel's own truth about the order as an HTTP callback, {@code times} times. */
    public List<String> callback(String channel, String ref, int times) {
        return callback(channel, ref, null, null, null, null, times);
    }

    /** Sends a callback with overridden fields (wrong amount, contradictory state, ...). */
    public List<String> callback(String channel, String ref, String status, Long amount, String channelTxnId,
                                 Instant completedAt, int times) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("merchantReference", ref);
        body.put("status", status);
        body.put("amount", amount);
        body.put("channelTxnId", channelTxnId);
        body.put("completedAt", completedAt == null ? null : completedAt.toString());
        body.put("times", times);
        Resp r = expectOk(http.send("POST", "/sim/control/callbacks", null, body));
        List<String> results = new ArrayList<>();
        for (JsonNode delivery : r.body()) {
            int status0 = delivery.get("httpStatus").asInt();
            String payload = delivery.get("body").asText();
            if (status0 == 200) {
                try {
                    results.add(Http.MAPPER.readTree(payload).get("result").asText());
                } catch (Exception e) {
                    results.add("UNPARSEABLE:" + payload);
                }
            } else {
                results.add("HTTP_" + status0);
            }
        }
        return results;
    }

    /**
     * Makes the channel generate its settlement file for the day (a new revision each call), with the
     * given known differences. Returns the file text.
     */
    public String generateSettlement(String channel, java.time.LocalDate day, Map<String, Object> differences) {
        return expectOk(http.send("POST", "/sim/control/settlements/" + channel + "/" + day + "/generate", null,
                differences == null ? Map.of() : differences)).raw();
    }

    /** The channel announces that its files for the day are complete. */
    public void settlementReady(String channel, java.time.LocalDate day) {
        expectOk(http.send("POST", "/sim/control/settlements/" + channel + "/" + day + "/ready", null, null));
    }

    public JsonNode state(String channel) {
        return expectOk(http.send("GET", "/sim/control/channels/" + channel + "/state", null, null)).body();
    }

    private static Resp expectOk(Resp r) {
        if (r.status() != 200) {
            throw new IllegalStateException("Simulator control call failed: " + r.status() + " " + r.raw());
        }
        return r;
    }
}
