package io.channelsim;

import io.channelsim.SimStore.InquiryBehavior;
import io.channelsim.SimStore.SubmitBehavior;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Scenario control. Exists only when sim.control.enabled=true (the drill profile). */
@RestController
@RequestMapping("/sim/control")
@ConditionalOnProperty(name = "sim.control.enabled", havingValue = "true")
public class SimControlController {

    public record Scenario(List<SubmitBehavior> submit, SubmitBehavior defaultSubmit, InquiryBehavior inquiry) {}

    public record Complete(String channel, String merchantReference, String status, Instant completedAt) {}

    public record Callback(String channel, String merchantReference, String status, Long amount,
                           String channelTxnId, Instant completedAt, String callbackUrl, Integer times) {}

    private final SimStore store;
    private final CallbackSender sender;
    private final SettlementStore settlements;

    public SimControlController(SimStore store, CallbackSender sender, SettlementStore settlements) {
        this.store = store;
        this.sender = sender;
        this.settlements = settlements;
    }

    /** Generates the settlement file for a day, optionally with known differences. Each call is a new revision. */
    @PostMapping(value = "/settlements/{channel}/{day}/generate", produces = "text/plain")
    public String generateSettlement(@PathVariable String channel, @PathVariable java.time.LocalDate day,
                                     @RequestBody(required = false) SettlementStore.GenerateRequest request) {
        return settlements.generate(channel, day, request);
    }

    /** The channel announces that the files for the day are complete. */
    @PostMapping("/settlements/{channel}/{day}/ready")
    public Map<String, Object> settlementReady(@PathVariable String channel, @PathVariable java.time.LocalDate day) {
        settlements.markReady(channel, day);
        return Map.of("result", "OK");
    }

    @PutMapping("/channels/{channel}/scenario")
    public Map<String, Object> scenario(@PathVariable String channel, @RequestBody Scenario scenario) {
        store.scenario(channel,
                scenario.submit() == null ? List.of() : scenario.submit(),
                scenario.defaultSubmit() == null ? SubmitBehavior.NORMAL : scenario.defaultSubmit(),
                scenario.inquiry() == null ? InquiryBehavior.NORMAL : scenario.inquiry());
        return Map.of("result", "OK");
    }

    @PostMapping("/channels/{channel}/release")
    public Map<String, Object> release(@PathVariable String channel) {
        store.release(channel);
        return Map.of("result", "OK");
    }

    @GetMapping("/channels/{channel}/state")
    public Map<String, Object> state(@PathVariable String channel) {
        return store.state(channel);
    }

    @PostMapping("/orders/complete")
    public ResponseEntity<Object> complete(@RequestBody Complete request) {
        if (!"SUCCEEDED".equals(request.status()) && !"FAILED".equals(request.status())) {
            return ResponseEntity.badRequest().body(Map.of("code", "INVALID_STATUS"));
        }
        Map<String, Object> view = store.complete(request.channel(), request.merchantReference(), request.status(),
                request.completedAt());
        if (view == null) {
            return ResponseEntity.status(404).body(Map.of("code", "ORDER_NOT_FOUND"));
        }
        return ResponseEntity.ok(view);
    }

    /**
     * Sends a callback {@code times} times. Fields default to the channel's own record of the order;
     * any of them can be overridden to produce wrong-amount or contradictory notifications.
     */
    @PostMapping("/callbacks")
    public ResponseEntity<Object> callbacks(@RequestBody Callback request) {
        SimOrder order = store.order(request.channel(), request.merchantReference());
        String status = request.status() != null ? request.status() : order == null ? null : order.state;
        Long amount = request.amount() != null ? request.amount() : order == null ? null : order.amount;
        String txnId = request.channelTxnId() != null ? request.channelTxnId()
                : order == null ? null : order.channelTxnId;
        Instant completedAt = request.completedAt() != null ? request.completedAt()
                : order != null && order.completedAt != null ? order.completedAt : null;
        String url = request.callbackUrl() != null ? request.callbackUrl() : order == null ? null : order.callbackUrl;
        if (completedAt == null && order != null && request.status() != null) {
            // an overridden status on an order the channel has not completed: stamp the acceptance time
            completedAt = order.acceptedAt;
        }
        if (url == null || amount == null || completedAt == null
                || !("SUCCEEDED".equals(status) || "FAILED".equals(status))) {
            return ResponseEntity.badRequest().body(Map.of("code", "CALLBACK_NOT_POSSIBLE", "message",
                    "order unknown or not terminal at the channel; give status, amount, completedAt and callbackUrl"));
        }
        int times = request.times() == null ? 1 : request.times();
        List<CallbackSender.Delivery> deliveries = new ArrayList<>();
        for (int i = 0; i < times; i++) {
            deliveries.add(sender.send(url, request.channel(), request.merchantReference(), status, amount, txnId,
                    completedAt.toString()));
        }
        return ResponseEntity.ok(deliveries);
    }
}
