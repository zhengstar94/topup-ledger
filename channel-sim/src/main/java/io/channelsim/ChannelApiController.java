package io.channelsim;

import io.channelsim.SimStore.Attempt;
import io.channelsim.SimStore.InquiryBehavior;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** The channel's public API as seen by the merchant (the ledger): place an order, query an order. */
@RestController
@RequestMapping("/channel/orders")
public class ChannelApiController {

    private static final Logger log = LoggerFactory.getLogger(ChannelApiController.class);

    public record OrderRequest(String channel, String merchantReference, Long amount, String currency,
                               String callbackUrl) {}

    private final SimStore store;
    private final SimProperties properties;
    private final AutoCompleter autoCompleter;

    public ChannelApiController(SimStore store, SimProperties properties, AutoCompleter autoCompleter) {
        this.store = store;
        this.properties = properties;
        this.autoCompleter = autoCompleter;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> place(@RequestBody OrderRequest request) {
        if (request.channel() == null || request.merchantReference() == null || request.amount() == null
                || request.amount() <= 0 || request.currency() == null) {
            return error(400, "INVALID_ORDER", "channel, merchantReference, positive amount and currency are required");
        }
        Attempt attempt = store.arrive(request.channel(), request.merchantReference());
        log.info("order request ref={} channel={} network behaviour={}", request.merchantReference(),
                request.channel(), attempt.behavior);
        switch (attempt.behavior) {
            case DROP_REQUEST -> {
                // The request is lost before the channel processes it; the caller only sees a timeout.
                pause(properties.dropHold());
                return error(504, "SIMULATED_NO_ANSWER", "request lost in transit");
            }
            case HOLD_BEFORE_PROCESSING -> {
                // The request is parked "in transit" and reaches the channel late, when released.
                try {
                    store.gate(request.channel()).await(properties.holdTimeout().toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            case DELAY -> pause(properties.delay());
            default -> { }
        }
        SimOrder order;
        try {
            order = store.accept(attempt, request.channel(), request.merchantReference(), request.amount(),
                    request.currency(), request.callbackUrl());
        } catch (SimStore.ParameterMismatch e) {
            return error(409, "PARAMETER_MISMATCH",
                    "merchantReference was already accepted with different parameters");
        }
        autoCompleter.accepted(order);
        if (attempt.behavior == SimStore.SubmitBehavior.ACCEPT_THEN_DROP_RESPONSE) {
            // The channel accepted the order but its answer never reaches the caller.
            pause(properties.dropHold());
            return error(504, "SIMULATED_NO_ANSWER", "response lost in transit");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", order.channel);
        body.put("merchantReference", order.merchantReference);
        body.put("state", "ACCEPTED");
        body.put("channelTxnId", order.channelTxnId);
        return ResponseEntity.ok(body);
    }

    @GetMapping("/{channel}/{merchantReference}")
    public ResponseEntity<Map<String, Object>> inquire(@PathVariable String channel,
                                                       @PathVariable String merchantReference) {
        InquiryBehavior behavior = store.inquiryBehavior(channel);
        if (behavior == InquiryBehavior.ERROR) {
            return error(500, "SIMULATED_INQUIRY_ERROR", "inquiry failed");
        }
        if (behavior == InquiryBehavior.NO_ANSWER) {
            pause(properties.dropHold());
            return error(504, "SIMULATED_NO_ANSWER", "inquiry answer lost in transit");
        }
        Map<String, Object> order = store.find(channel, merchantReference);
        if (order == null) {
            return error(404, "ORDER_NOT_FOUND", "no such order at the channel");
        }
        return ResponseEntity.ok(order);
    }

    private static ResponseEntity<Map<String, Object>> error(int status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        return ResponseEntity.status(status).body(body);
    }

    private static void pause(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
