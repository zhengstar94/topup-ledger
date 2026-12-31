package io.topupledger.outbox;

import io.topupledger.common.LedgerProperties;
import io.topupledger.outbox.OutboxRelay.BatchDelivery;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Timer for the outbox relay. Disabled in the drill profile, where drills run the relay explicitly.
 *
 * <p>Each trigger runs a bounded continuous drain: keep claiming full batches until the queue is
 * empty (or a partial batch is seen), or until the configured per-round batch / duration caps are
 * hit. Duration is checked only between batches so an in-flight send is never interrupted.
 * Overlapping triggers are rejected; the reentry flag is always cleared on exit.
 */
@Component
@ConditionalOnProperty(name = "ledger.scheduling.enabled", havingValue = "true")
public class OutboxScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxScheduler.class);

    private final OutboxRelay relay;
    private final int maxBatchesPerRound;
    private final Duration maxRoundDuration;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public OutboxScheduler(OutboxRelay relay, LedgerProperties properties) {
        this.relay = relay;
        LedgerProperties.Scheduling scheduling = properties.scheduling();
        this.maxBatchesPerRound = scheduling.outboxMaxBatchesPerRound();
        this.maxRoundDuration = scheduling.outboxMaxRoundDuration();
    }

    @Scheduled(fixedDelayString = "${ledger.scheduling.outbox-delay}", scheduler = "outboxTaskScheduler")
    public void deliver() {
        if (!running.compareAndSet(false, true)) {
            log.debug("Outbox drain skipped: previous round still running");
            return;
        }
        try {
            drainOnce();
        } catch (RuntimeException e) {
            log.error("Outbox relay drain failed", e);
        } finally {
            running.set(false);
        }
    }

    /** One bounded drain round. Package-visible for lightweight correctness tests. */
    void drainOnce() {
        final int batchSize = relay.batchSize();
        final long deadlineNanos = System.nanoTime() + maxRoundDuration.toNanos();
        int batches = 0;
        while (true) {
            BatchDelivery batch = relay.deliverBatch();
            batches++;
            if (batch.empty() || !batch.fullBatch(batchSize)) {
                return;
            }
            if (batches >= maxBatchesPerRound) {
                log.debug("Outbox drain yielded after {} full batches (max per round)", batches);
                return;
            }
            // Duration cap is checked only after a batch finishes, before starting the next one.
            if (System.nanoTime() >= deadlineNanos) {
                log.debug("Outbox drain yielded after {} batches (max round duration {})", batches, maxRoundDuration);
                return;
            }
        }
    }

    /** Visible for tests: whether a drain round currently holds the reentry lock. */
    public boolean isRunning() {
        return running.get();
    }
}
