package io.topupledger.common;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Deterministic fault injection at fixed named points. Disabled (a no-op that cannot be armed)
 * unless ledger.fault-injection.enabled=true, which only the drill profile sets.
 */
@Component
public class FaultInjector {

    private static final Logger log = LoggerFactory.getLogger(FaultInjector.class);

    public enum Action { CRASH, BLOCK }

    public record Hit(String point, Action action, String thread, Instant wallTime) {}

    private static final class Armed {
        final Action action;
        int remaining;
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        Armed(Action action, int remaining) {
            this.action = action;
            this.remaining = remaining;
        }
    }

    private final boolean enabled;
    private final Map<String, Armed> armed = new ConcurrentHashMap<>();
    private final List<Hit> hits = new ArrayList<>();

    public FaultInjector(LedgerProperties properties) {
        this.enabled = properties.faultInjection() != null && properties.faultInjection().enabled();
    }

    public boolean enabled() {
        return enabled;
    }

    /** Called by business code at a named point. */
    public void hit(String point) {
        if (!enabled) {
            return;
        }
        Armed a = armed.get(point);
        if (a == null) {
            return;
        }
        synchronized (a) {
            if (a.remaining <= 0) {
                return;
            }
            a.remaining--;
        }
        synchronized (hits) {
            hits.add(new Hit(point, a.action, Thread.currentThread().getName(), Instant.now()));
        }
        log.warn("FAULT-INJECTION fired: point={} action={}", point, a.action);
        if (a.action == Action.CRASH) {
            throw new SimulatedCrash(point);
        }
        a.reached.countDown();
        try {
            if (!a.release.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Blocked injection point was never released: " + point);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        log.warn("FAULT-INJECTION released: point={}", point);
    }

    /** The next {@code times} passes through the point abort as a simulated crash. */
    public void armCrash(String point, int times) {
        requireEnabled();
        armed.put(point, new Armed(Action.CRASH, times));
    }

    /** The next pass through the point parks until {@link #release(String)}. */
    public void armBlock(String point) {
        requireEnabled();
        armed.put(point, new Armed(Action.BLOCK, 1));
    }

    public boolean awaitReached(String point, long timeoutMillis) throws InterruptedException {
        Armed a = armed.get(point);
        return a != null && a.reached.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    public void release(String point) {
        Armed a = armed.get(point);
        if (a != null) {
            a.release.countDown();
        }
    }

    public void clear() {
        armed.values().forEach(a -> a.release.countDown());
        armed.clear();
    }

    public List<Hit> hits() {
        synchronized (hits) {
            return List.copyOf(hits);
        }
    }

    private void requireEnabled() {
        if (!enabled) {
            throw new IllegalStateException("Fault injection is only available in the drill profile");
        }
    }
}
