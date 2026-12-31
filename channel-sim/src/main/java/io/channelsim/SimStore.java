package io.channelsim;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import org.springframework.stereotype.Component;

/** In-memory state of the simulated channel: accepted orders, submit attempts and scenario settings. */
@Component
public class SimStore {

    public enum SubmitBehavior { NORMAL, ACCEPT_THEN_DROP_RESPONSE, DROP_REQUEST, HOLD_BEFORE_PROCESSING, DELAY }

    public enum InquiryBehavior { NORMAL, ERROR, NO_ANSWER }

    /** One order request that reached the simulator's HTTP port, processed or not. */
    public static final class Attempt {
        final String merchantReference;
        final SubmitBehavior behavior;
        volatile boolean processed;

        Attempt(String merchantReference, SubmitBehavior behavior) {
            this.merchantReference = merchantReference;
            this.behavior = behavior;
        }
    }

    public static final class ParameterMismatch extends RuntimeException {}

    private static final class ChannelState {
        final Map<String, SimOrder> orders = new LinkedHashMap<>();
        final List<Attempt> attempts = new ArrayList<>();
        final Deque<SubmitBehavior> submitQueue = new ArrayDeque<>();
        SubmitBehavior defaultSubmit = SubmitBehavior.NORMAL;
        InquiryBehavior inquiry = InquiryBehavior.NORMAL;
        CountDownLatch gate = new CountDownLatch(1);
    }

    private final Map<String, ChannelState> channels = new LinkedHashMap<>();
    private final Clock clock;

    public SimStore(Clock clock) {
        this.clock = clock;
    }

    private ChannelState channel(String code) {
        return channels.computeIfAbsent(code, c -> new ChannelState());
    }

    public synchronized void scenario(String code, List<SubmitBehavior> queue, SubmitBehavior defaultSubmit,
                                      InquiryBehavior inquiry) {
        ChannelState c = channel(code);
        c.submitQueue.clear();
        c.submitQueue.addAll(queue);
        c.defaultSubmit = defaultSubmit;
        c.inquiry = inquiry;
    }

    /** Registers an arriving order request and decides how the network treats it. */
    public synchronized Attempt arrive(String code, String merchantReference) {
        ChannelState c = channel(code);
        SubmitBehavior behavior = c.submitQueue.isEmpty() ? c.defaultSubmit : c.submitQueue.poll();
        Attempt attempt = new Attempt(merchantReference, behavior);
        c.attempts.add(attempt);
        return attempt;
    }

    public synchronized CountDownLatch gate(String code) {
        return channel(code).gate;
    }

    /** Lets every request parked "in transit" for this channel through. */
    public synchronized void release(String code) {
        ChannelState c = channel(code);
        c.gate.countDown();
        c.gate = new CountDownLatch(1);
    }

    public synchronized InquiryBehavior inquiryBehavior(String code) {
        return channel(code).inquiry;
    }

    /**
     * Accepts an order idempotently by (channel, merchant_reference): the same reference is accepted
     * once; the same reference with different parameters is rejected.
     */
    public synchronized SimOrder accept(Attempt attempt, String code, String merchantReference, long amount,
                                        String currency, String callbackUrl) {
        ChannelState c = channel(code);
        attempt.processed = true;
        SimOrder existing = c.orders.get(merchantReference);
        if (existing != null) {
            if (existing.amount != amount || !existing.currency.equals(currency)) {
                throw new ParameterMismatch();
            }
            existing.duplicateSubmits++;
            return existing;
        }
        SimOrder order = new SimOrder(code, merchantReference, amount, currency, callbackUrl,
                "SIMTXN-" + UUID.randomUUID(), clock.instant());
        c.orders.put(merchantReference, order);
        return order;
    }

    public synchronized Map<String, Object> find(String code, String merchantReference) {
        SimOrder o = channel(code).orders.get(merchantReference);
        return o == null ? null : o.view();
    }

    public synchronized SimOrder order(String code, String merchantReference) {
        return channel(code).orders.get(merchantReference);
    }

    /** Moves an accepted order to a terminal state at the channel. A terminal order never changes. */
    public synchronized Map<String, Object> complete(String code, String merchantReference, String status,
                                                     Instant completedAt) {
        SimOrder o = channel(code).orders.get(merchantReference);
        if (o == null) {
            return null;
        }
        if (!o.terminal()) {
            o.state = status;
            o.completedAt = completedAt == null ? clock.instant() : completedAt;
        }
        return o.view();
    }

    /** Orders the channel completed as SUCCEEDED on the given UTC day, in acceptance order. */
    public synchronized List<SimOrder> succeededOn(String code, java.time.LocalDate day) {
        return channel(code).orders.values().stream()
                .filter(o -> "SUCCEEDED".equals(o.state)
                        && o.completedAt.atOffset(java.time.ZoneOffset.UTC).toLocalDate().equals(day))
                .toList();
    }

    public synchronized Map<String, Object> state(String code) {
        ChannelState c = channel(code);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("channel", code);
        m.put("orders", c.orders.values().stream().map(SimOrder::view).toList());
        List<Map<String, Object>> attempts = new ArrayList<>();
        for (Attempt a : c.attempts) {
            Map<String, Object> am = new LinkedHashMap<>();
            am.put("merchantReference", a.merchantReference);
            am.put("behavior", a.behavior.name());
            am.put("processed", a.processed);
            attempts.add(am);
        }
        m.put("attempts", attempts);
        return m;
    }
}
