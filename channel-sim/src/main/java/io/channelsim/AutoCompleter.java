package io.channelsim;

import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/**
 * Outside drills the simulator behaves like a well-behaved channel: shortly after accepting an order
 * it completes it as SUCCEEDED and calls back once. Drills switch this off and drive every step.
 */
@Component
public class AutoCompleter {

    private final SimProperties properties;
    private final SimStore store;
    private final CallbackSender sender;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "sim-auto-complete");
        t.setDaemon(true);
        return t;
    });

    public AutoCompleter(SimProperties properties, SimStore store, CallbackSender sender) {
        this.properties = properties;
        this.store = store;
        this.sender = sender;
    }

    public void accepted(SimOrder order) {
        if (!properties.autoComplete().enabled() || order.duplicateSubmits > 0 || order.callbackUrl == null) {
            return;
        }
        executor.schedule(() -> {
            Map<String, Object> view = store.complete(order.channel, order.merchantReference, "SUCCEEDED", null);
            sender.send(order.callbackUrl, order.channel, order.merchantReference, (String) view.get("state"),
                    order.amount, order.channelTxnId, (String) view.get("completedAt"));
        }, properties.autoComplete().delay().toMillis(), TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        executor.shutdownNow();
    }
}
