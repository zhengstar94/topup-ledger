package io.topupledger.drills.support;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.common.FaultInjector;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Base of every drill class: one isolated environment per class, one report per scenario, and the
 * global ledger audit after every scenario. An audit failure fails the drill.
 */
@ExtendWith(DrillReportExtension.class)
public abstract class DrillBase {

    protected static final String CLIENT = "drill-client";

    protected DrillEnv env;
    protected DrillReport report;
    private int faultHitsSeen;

    protected Map<String, Object> extraAppProperties() {
        return Map.of();
    }

    @BeforeAll
    void startEnvironment() {
        env = DrillEnv.start(extraAppProperties());
    }

    @AfterAll
    void stopEnvironment() {
        if (env != null) {
            env.close();
        }
    }

    @BeforeEach
    void beginDrill(TestInfo info) {
        Method method = info.getTestMethod().orElseThrow();
        Drill drill = method.getAnnotation(Drill.class);
        if (drill == null) {
            throw new IllegalStateException("Drill method without @Drill: " + method);
        }
        report = new DrillReport(drill, env.db);
        env.faults().clear();
        faultHitsSeen = env.faults().hits().size();
    }

    @AfterEach
    void auditAfterDrill() {
        collectFaultHits();
        env.faults().clear();
        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        report.audit(audit);
        assertThat(audit.checks().stream().filter(c -> !c.passed()).toList())
                .as("global ledger audit violations")
                .isEmpty();
    }

    /** Copies newly fired fault injections into the report. Call before restarting the application. */
    protected void collectFaultHits() {
        var hits = env.faults().hits();
        for (int i = faultHitsSeen; i < hits.size(); i++) {
            FaultInjector.Hit hit = hits.get(i);
            report.faultHit(hit.action() + " at " + hit.point() + " (thread " + hit.thread() + ")");
        }
        faultHitsSeen = hits.size();
    }

    protected void restartApp() {
        collectFaultHits();
        env.restartApp();
        faultHitsSeen = 0;
    }

    DrillReport currentReport() {
        return report;
    }

    /** Funds a wallet through the normal path: top-up, channel success, one callback. Returns [topupId, ref]. */
    protected FundedTopup fund(long wallet, long amount) {
        String channel = env.newChannel();
        var r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        String ref = r.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        return new FundedTopup(r.body().get("topupId").asLong(), ref, channel);
    }

    protected record FundedTopup(long topupId, String ref, String channel) {}

    protected static String key() {
        return "key-" + UUID.randomUUID();
    }

    /** Polls a condition that depends on another thread finishing (never used to wait for time-based logic). */
    protected static void awaitTrue(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("Timed out waiting for: " + what);
    }
}
