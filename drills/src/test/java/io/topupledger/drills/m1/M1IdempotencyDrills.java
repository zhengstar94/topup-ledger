package io.topupledger.drills.m1;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.common.FaultPoints;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m1")
class M1IdempotencyDrills extends DrillBase {

    @Test
    @Drill(milestone = "m1", scenario = "m1-01-client-timeout-then-retry",
            title = "Client request times out, client retries with the same key: one order, one posting",
            injectionPoint = FaultPoints.TOPUP_AFTER_ORDER_PERSISTED + " (BLOCK)")
    void clientTimeoutThenRetry() throws Exception {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        String key = key();

        report.step("Arm BLOCK at '" + FaultPoints.TOPUP_AFTER_ORDER_PERSISTED
                + "': the first request hangs after the PENDING order is committed");
        env.faults().armBlock(FaultPoints.TOPUP_AFTER_ORDER_PERSISTED);

        report.step("POST /api/topups with a 700 ms client timeout -> real client-side HTTP timeout");
        assertThatThrownBy(() -> env.api.topupWithClientTimeout(CLIENT, key, wallet, 5_000, channel,
                Duration.ofMillis(700))).isInstanceOf(HttpTimeoutException.class);
        assertThat(env.faults().awaitReached(FaultPoints.TOPUP_AFTER_ORDER_PERSISTED, 5_000)).isTrue();

        report.step("Retry with the same Idempotency-Key while the first request is still hanging");
        Resp retry = env.api.topup(CLIENT, key, wallet, 5_000, channel);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(retry.header("Idempotent-Replay")).isEqualTo("true");
        long topupId = retry.body().get("topupId").asLong();
        String ref = retry.body().get("merchantReference").asText();

        report.step("Release the hanging request; it places the order at the channel");
        env.faults().release(FaultPoints.TOPUP_AFTER_ORDER_PERSISTED);
        awaitTrue("channel accepted the order", () -> env.db.count(
                "SELECT COUNT(*) FROM topup_order WHERE id = ? AND last_submit_result = 'ACCEPTED'", topupId) == 1);

        report.step("Retry once more: same order is returned");
        Resp again = env.api.topup(CLIENT, key, wallet, 5_000, channel);
        assertThat(again.body().get("topupId").asLong()).isEqualTo(topupId);

        report.step("Channel completes the order and calls back once");
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");

        assertThat(report.query("orders for this key",
                "SELECT id, status, amount FROM topup_order WHERE client_id = ? AND idempotency_key = ?",
                CLIENT, key)).hasSize(1);
        assertThat(report.query("top-up postings for this reference",
                "SELECT id, type, business_id FROM ledger_transaction WHERE business_id = ?", ref)).hasSize(1);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(5_000);
        assertThat(env.simApi.state(channel).get("orders")).hasSize(1);
        report.observe("wallet balance", env.api.balance(CLIENT, wallet));
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-02-concurrent-same-key",
            title = "Concurrent requests with the same key: 'in progress' while the first runs, one order in total",
            injectionPoint = FaultPoints.IDEMPOTENCY_AFTER_CLAIM + " (BLOCK)")
    void concurrentSameKey() throws Exception {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        String key = key();

        report.step("Arm BLOCK at '" + FaultPoints.IDEMPOTENCY_AFTER_CLAIM + "': request A holds the key, unfinished");
        env.faults().armBlock(FaultPoints.IDEMPOTENCY_AFTER_CLAIM);
        CompletableFuture<Resp> a = CompletableFuture.supplyAsync(
                () -> env.api.topup(CLIENT, key, wallet, 1_200, channel));
        assertThat(env.faults().awaitReached(FaultPoints.IDEMPOTENCY_AFTER_CLAIM, 5_000)).isTrue();

        report.step("Request B with the same key while A is in flight -> 409 REQUEST_IN_PROGRESS, nothing created");
        Resp b = env.api.topup(CLIENT, key, wallet, 1_200, channel);
        assertThat(b.status()).isEqualTo(409);
        assertThat(b.code()).isEqualTo("REQUEST_IN_PROGRESS");
        assertThat(env.db.count("SELECT COUNT(*) FROM topup_order WHERE idempotency_key = ?", key)).isZero();

        report.step("Release A -> 201; request C afterwards replays A's result");
        env.faults().release(FaultPoints.IDEMPOTENCY_AFTER_CLAIM);
        Resp ra = a.get();
        assertThat(ra.status()).isEqualTo(201);
        assertThat(ra.header("Idempotent-Replay")).isEqualTo("false");
        Resp c = env.api.topup(CLIENT, key, wallet, 1_200, channel);
        assertThat(c.status()).isEqualTo(201);
        assertThat(c.header("Idempotent-Replay")).isEqualTo("true");
        assertThat(c.body().get("topupId").asLong()).isEqualTo(ra.body().get("topupId").asLong());

        report.step("Burst: 8 threads fire the same new key at once (no injection)");
        String burstKey = key();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Resp>> futures = new ArrayList<>();
        Callable<Resp> call = () -> env.api.topup(CLIENT, burstKey, wallet, 700, channel);
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(call));
        }
        int created = 0;
        List<String> outcomes = new ArrayList<>();
        for (Future<Resp> f : futures) {
            Resp r = f.get();
            outcomes.add(r.status() + (r.status() == 201 ? "/replay=" + r.header("Idempotent-Replay") : "/" + r.code()));
            assertThat(r.status()).isIn(201, 409);
            if (r.status() == 201 && "false".equals(r.header("Idempotent-Replay"))) {
                created++;
            }
        }
        pool.shutdown();
        report.observe("burst outcomes", outcomes);
        assertThat(created).isEqualTo(1);

        assertThat(report.query("orders per key",
                "SELECT idempotency_key, COUNT(*) AS orders FROM topup_order WHERE idempotency_key IN (?, ?) "
                        + "GROUP BY idempotency_key ORDER BY 1", key, burstKey))
                .allSatisfy(row -> assertThat(row.get("orders")).isEqualTo(1L)).hasSize(2);

        report.step("Confirm both orders once each; each posts exactly once");
        for (var row : env.db.rows("SELECT merchant_reference FROM topup_order WHERE idempotency_key IN (?, ?)",
                key, burstKey)) {
            String ref = (String) row.get("merchant_reference");
            awaitTrue("channel accepted " + ref, () -> env.db.count(
                    "SELECT COUNT(*) FROM topup_order WHERE merchant_reference = ? AND last_submit_result = 'ACCEPTED'",
                    ref) == 1);
            env.simApi.complete(channel, ref, "SUCCEEDED", null);
            assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        }
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(1_900);
        assertThat(report.query("postings", "SELECT type, business_id FROM ledger_transaction t "
                + "JOIN topup_order o ON o.merchant_reference = t.business_id WHERE o.wallet_id = ?", wallet))
                .hasSize(2);
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-03-same-key-different-amount",
            title = "Same idempotency key with a different amount is rejected")
    void sameKeyDifferentAmount() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        String key = key();

        report.step("POST /api/topups amount=1000");
        Resp first = env.api.topup(CLIENT, key, wallet, 1_000, channel);
        assertThat(first.status()).isEqualTo(201);

        report.step("POST /api/topups with the same key but amount=9999 -> 422 IDEMPOTENCY_KEY_REUSED");
        Resp second = env.api.topup(CLIENT, key, wallet, 9_999, channel);
        assertThat(second.status()).isEqualTo(422);
        assertThat(second.code()).isEqualTo("IDEMPOTENCY_KEY_REUSED");
        report.observe("second response", second.raw());

        report.step("Same key, same amount again -> original order replayed");
        Resp third = env.api.topup(CLIENT, key, wallet, 1_000, channel);
        assertThat(third.status()).isEqualTo(201);
        assertThat(third.body().get("topupId").asLong()).isEqualTo(first.body().get("topupId").asLong());

        assertThat(report.query("orders for this key",
                "SELECT id, amount, status FROM topup_order WHERE idempotency_key = ?", key))
                .hasSize(1).first().satisfies(row -> assertThat(row.get("amount")).isEqualTo(1_000L));
        assertThat(report.query("same key under another client is a different key",
                "SELECT client_id, idempotency_key FROM idempotency_record WHERE idempotency_key = ?", key))
                .hasSize(1);
        Resp otherClient = env.api.topup("other-client", key, env.api.createWallet("other-client"), 9_999, channel);
        assertThat(otherClient.status()).isEqualTo(201);
    }
}
