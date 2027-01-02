package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.topupledger.common.LedgerProperties;
import io.topupledger.common.LedgerSchedulingConfig;
import io.topupledger.outbox.OutboxRelay;
import io.topupledger.outbox.OutboxRelay.BatchDelivery;
import io.topupledger.outbox.OutboxRelay.Outcome;
import io.topupledger.outbox.OutboxScheduler;
import io.topupledger.topup.TopupInquiryJob;
import io.topupledger.topup.TopupScheduler;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Lightweight Phase 1 correctness: bounded outbox drain, reentry safety, and isolated scheduler
 * channels. Uses mocks / in-process Spring scheduling only — no 10k/100k backlog and no CI heavy path.
 */
@Tag("outbox-phase1")
class OutboxPhase1Tests {

    private AnnotationConfigApplicationContext springCtx;

    @AfterEach
    void closeSpring() {
        if (springCtx != null) {
            springCtx.close();
            springCtx = null;
        }
    }

    @Test
    void continuousDrainEmptiesMultiBatchBacklogWithoutSpin() {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        AtomicInteger calls = new AtomicInteger();
        when(relay.deliverBatch()).thenAnswer(inv -> {
            int n = calls.incrementAndGet();
            if (n <= 3) {
                return fullBatch(50);
            }
            if (n == 4) {
                return fullBatch(20); // partial => drained
            }
            throw new IllegalStateException("should not spin after partial batch");
        });

        OutboxScheduler scheduler = newScheduler(relay, 100, Duration.ofSeconds(30));
        scheduler.deliver();

        assertThat(calls.get()).isEqualTo(4);
        verify(relay, times(4)).deliverBatch();
    }

    @Test
    void yieldsAfterMaxBatchesPerRound() {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        AtomicInteger calls = new AtomicInteger();
        when(relay.deliverBatch()).thenAnswer(inv -> {
            calls.incrementAndGet();
            return fullBatch(50);
        });

        OutboxScheduler scheduler = newScheduler(relay, 3, Duration.ofSeconds(30));
        scheduler.deliver();

        assertThat(calls.get()).isEqualTo(3);
        verify(relay, times(3)).deliverBatch();
    }

    @Test
    void yieldsAfterMaxRoundDurationCheckedBetweenBatches() throws Exception {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean secondBatchFullyCompleted = new AtomicBoolean(false);
        when(relay.deliverBatch()).thenAnswer(inv -> {
            int n = calls.incrementAndGet();
            // Generous single-batch block so shared CI jitter cannot collapse the window.
            Thread.sleep(1000);
            if (n == 2) {
                secondBatchFullyCompleted.set(true);
            }
            return fullBatch(50);
        });

        // After batch 1 (~1000ms): 1000 < 1500 → continue (500ms safety margin).
        // After batch 2 (~2000ms): duration exceeded → stop before batch 3.
        // In-flight batch 2 is never interrupted (duration checked only between batches).
        OutboxScheduler scheduler = newScheduler(relay, 100, Duration.ofMillis(1500));
        long t0 = System.nanoTime();
        scheduler.deliver();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;

        assertThat(calls.get()).isEqualTo(2);
        assertThat(secondBatchFullyCompleted.get()).isTrue();
        assertThat(elapsedMs).isGreaterThanOrEqualTo(1900);
        assertThat(elapsedMs).isLessThan(8000);
        verify(relay, times(2)).deliverBatch();
    }

    @Test
    void emptyQueueDoesNotSpin() {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        when(relay.deliverBatch()).thenReturn(new BatchDelivery(List.of(), 0));

        OutboxScheduler scheduler = newScheduler(relay, 100, Duration.ofSeconds(30));
        scheduler.deliver();

        verify(relay, times(1)).deliverBatch();
    }

    @Test
    void batchExceptionClearsReentryLockAndNextScheduleContinues() {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        AtomicInteger calls = new AtomicInteger();
        when(relay.deliverBatch()).thenAnswer(inv -> {
            int n = calls.incrementAndGet();
            if (n == 1) {
                throw new RuntimeException("simulated batch failure");
            }
            return new BatchDelivery(List.of(), 0);
        });

        OutboxScheduler scheduler = newScheduler(relay, 100, Duration.ofSeconds(30));
        scheduler.deliver(); // swallows exception, clears lock
        assertThat(scheduler.isRunning()).isFalse();

        scheduler.deliver(); // next schedule continues
        assertThat(calls.get()).isEqualTo(2);
        assertThat(scheduler.isRunning()).isFalse();
    }

    @Test
    void concurrentTriggerDoesNotOverlapDrain() throws Exception {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        CountDownLatch inBatch = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        when(relay.deliverBatch()).thenAnswer(inv -> {
            calls.incrementAndGet();
            inBatch.countDown();
            if (!release.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("release timeout");
            }
            return new BatchDelivery(List.of(), 0);
        });

        OutboxScheduler scheduler = newScheduler(relay, 100, Duration.ofSeconds(30));
        Thread first = new Thread(scheduler::deliver, "drain-1");
        first.start();
        assertThat(inBatch.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(scheduler.isRunning()).isTrue();

        scheduler.deliver(); // concurrent trigger must no-op
        assertThat(calls.get()).isEqualTo(1);

        release.countDown();
        first.join(5_000);
        assertThat(first.isAlive()).isFalse();
        assertThat(scheduler.isRunning()).isFalse();

        scheduler.deliver();
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void springContextRegistersIsolatedSchedulersWhenEnabled() throws Exception {
        OutboxRelay relay = mock(OutboxRelay.class);
        when(relay.batchSize()).thenReturn(50);
        TopupInquiryJob job = mock(TopupInquiryJob.class);

        CountDownLatch outboxEntered = new CountDownLatch(1);
        CountDownLatch outboxRelease = new CountDownLatch(1);
        CountDownLatch topupDone = new CountDownLatch(1);
        AtomicReference<String> outboxThread = new AtomicReference<>();
        AtomicReference<String> topupThread = new AtomicReference<>();
        AtomicBoolean topupRanWhileOutboxBlocked = new AtomicBoolean(false);

        when(relay.deliverBatch()).thenAnswer(inv -> {
            outboxThread.set(Thread.currentThread().getName());
            outboxEntered.countDown();
            if (!outboxRelease.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("outbox hold timeout");
            }
            return new BatchDelivery(List.of(), 0);
        });
        when(job.runOnce()).thenAnswer(inv -> {
            topupThread.set(Thread.currentThread().getName());
            topupRanWhileOutboxBlocked.set(outboxRelease.getCount() > 0);
            topupDone.countDown();
            return 1;
        });

        springCtx = openSchedulingContext(true, relay, job, testProperties(100, Duration.ofSeconds(30)));

        assertThat(springCtx.getBeansOfType(LedgerSchedulingConfig.class)).hasSize(1);
        assertThat(springCtx.getBeansOfType(OutboxScheduler.class)).hasSize(1);
        assertThat(springCtx.getBeansOfType(TopupScheduler.class)).hasSize(1);
        assertThat(springCtx.containsBean(LedgerSchedulingConfig.OUTBOX_SCHEDULER)).isTrue();
        assertThat(springCtx.containsBean(LedgerSchedulingConfig.TOPUP_SCHEDULER)).isTrue();

        Scheduled outboxAnn = OutboxScheduler.class.getMethod("deliver").getAnnotation(Scheduled.class);
        Scheduled topupAnn = TopupScheduler.class.getMethod("inquire").getAnnotation(Scheduled.class);
        assertThat(outboxAnn.scheduler()).isEqualTo(LedgerSchedulingConfig.OUTBOX_SCHEDULER);
        assertThat(topupAnn.scheduler()).isEqualTo(LedgerSchedulingConfig.TOPUP_SCHEDULER);

        assertThat(outboxEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(topupDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(topupRanWhileOutboxBlocked.get()).isTrue();
        assertThat(outboxThread.get()).startsWith("outbox-sched-");
        assertThat(topupThread.get()).startsWith("topup-sched-");
        assertThat(topupThread.get()).isNotEqualTo(outboxThread.get());

        outboxRelease.countDown();
    }

    @Test
    void springContextDoesNotCreateSchedulerBeansWhenDisabled() {
        OutboxRelay relay = mock(OutboxRelay.class);
        TopupInquiryJob job = mock(TopupInquiryJob.class);
        springCtx = openSchedulingContext(false, relay, job, testProperties(100, Duration.ofSeconds(30)));

        assertThat(springCtx.getBeansOfType(LedgerSchedulingConfig.class)).isEmpty();
        assertThat(springCtx.getBeansOfType(OutboxScheduler.class)).isEmpty();
        assertThat(springCtx.getBeansOfType(TopupScheduler.class)).isEmpty();
        assertThat(springCtx.containsBean(LedgerSchedulingConfig.OUTBOX_SCHEDULER)).isFalse();
        assertThat(springCtx.containsBean(LedgerSchedulingConfig.TOPUP_SCHEDULER)).isFalse();
    }

    @Test
    void topupSchedulerInvokesInquiryJob() {
        TopupInquiryJob job = mock(TopupInquiryJob.class);
        when(job.runOnce()).thenReturn(1);
        TopupScheduler scheduler = new TopupScheduler(job);
        scheduler.inquire();
        verify(job, times(1)).runOnce();
    }

    private static AnnotationConfigApplicationContext openSchedulingContext(
            boolean enabled,
            OutboxRelay relay,
            TopupInquiryJob job,
            LedgerProperties properties) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("outbox-phase1-test", java.util.Map.of(
                "ledger.scheduling.enabled", Boolean.toString(enabled),
                "ledger.scheduling.outbox-delay", "50",
                "ledger.scheduling.inquiry-delay", "50")));

        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        ctx.setEnvironment(environment);
        ctx.registerBean(OutboxRelay.class, () -> relay);
        ctx.registerBean(TopupInquiryJob.class, () -> job);
        ctx.registerBean(LedgerProperties.class, () -> properties);
        ctx.register(LedgerSchedulingConfig.class, OutboxScheduler.class, TopupScheduler.class);
        ctx.refresh();
        return ctx;
    }

    private static OutboxScheduler newScheduler(OutboxRelay relay, int maxBatches, Duration maxDuration) {
        return new OutboxScheduler(relay, testProperties(maxBatches, maxDuration));
    }

    private static LedgerProperties testProperties(int maxBatches, Duration maxDuration) {
        return new LedgerProperties(
                "USD",
                "http://127.0.0.1/callback",
                new LedgerProperties.CallbackSignature(
                        true, "local-demo-callback-hmac-secret-do-not-use-in-prod", Duration.ofSeconds(300)),
                new LedgerProperties.OpsAuth(
                        true, java.util.Map.of("operator-a", "local-demo-ops-token-operator-a-0001")),
                new LedgerProperties.Channel("http://127.0.0.1:8090", Duration.ofMillis(100), Duration.ofMillis(400)),
                new LedgerProperties.Idempotency(Duration.ofSeconds(30)),
                new LedgerProperties.Topup(3, new LedgerProperties.Topup.Inquiry(
                        Duration.ofSeconds(30), Duration.ofMinutes(2), 10)),
                new LedgerProperties.Scheduling(
                        true, Duration.ofMillis(50), Duration.ofMillis(50), maxBatches, maxDuration),
                new LedgerProperties.Kafka(false, "wallet-events-test", 1),
                new LedgerProperties.Outbox(
                        50, Duration.ofSeconds(30), 8, Duration.ofMillis(100), Duration.ofSeconds(5), 10),
                new LedgerProperties.FaultInjection(false));
    }

    private static BatchDelivery fullBatch(int claimed) {
        List<Outcome> outcomes = List.of(new Outcome(
                UUID.randomUUID(), UUID.randomUUID(), 1, OutboxRelay.Result.SENT, null));
        return new BatchDelivery(outcomes, claimed);
    }
}
