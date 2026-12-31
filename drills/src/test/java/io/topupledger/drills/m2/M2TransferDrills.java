package io.topupledger.drills.m2;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.common.FaultPoints;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m2")
class M2TransferDrills extends DrillBase {

    private Resp transfer(String key, long from, long to, long amount) {
        return env.api.post(CLIENT, key, "/api/transfers",
                Map.of("fromWalletId", from, "toWalletId", to, "amount", amount));
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-04-concurrent-transfers-do-not-overdraw",
            title = "Ten concurrent transfers of 300 compete for a balance of 1000: exactly three succeed")
    void concurrentTransfersDoNotOverdraw() throws Exception {
        long a = env.api.createWallet(CLIENT);
        long b = env.api.createWallet(CLIENT);
        fund(a, 1_000);

        report.step("Fire 10 transfers A->B of 300 each at the same moment, each with its own key");
        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<Resp>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            futures.add(pool.submit(() -> {
                go.await();
                return transfer(key(), a, b, 300);
            }));
        }
        go.countDown();
        List<String> outcomes = new ArrayList<>();
        for (Future<Resp> f : futures) {
            Resp r = f.get();
            outcomes.add(r.status() == 201 ? "201" : r.status() + "/" + r.code());
        }
        pool.shutdown();
        report.observe("outcomes", outcomes);
        assertThat(outcomes).filteredOn("201"::equals).hasSize(3);
        assertThat(outcomes).filteredOn("422/INSUFFICIENT_FUNDS"::equals).hasSize(7);

        assertThat(report.query("balances", "SELECT account_id, balance FROM wallet WHERE account_id IN (?, ?) "
                + "ORDER BY account_id", a, b)).extracting(r -> r.get("balance")).containsExactly(100L, 900L);
        assertThat(report.query("transfer postings", "SELECT COUNT(*) AS n FROM transfer_order "
                + "WHERE from_wallet_id = ?", a).get(0)).containsEntry("n", 3L);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE account_id = ? AND direction = 'DEBIT'", a))
                .isEqualTo(3);
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-05-opposing-transfers-no-deadlock",
            title = "A->B and B->A transfers running against each other: no deadlock, exact result")
    void opposingTransfers() throws Exception {
        long a = env.api.createWallet(CLIENT);
        long b = env.api.createWallet(CLIENT);
        fund(a, 10_000);
        fund(b, 10_000);
        long deadlocksBefore = env.db.count(
                "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()");

        report.step("60 transfers A->B of 7 and 60 transfers B->A of 11, interleaved on 16 threads");
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<Resp>> futures = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            futures.add(pool.submit(() -> {
                go.await();
                return transfer(key(), a, b, 7);
            }));
            futures.add(pool.submit(() -> {
                go.await();
                return transfer(key(), b, a, 11);
            }));
        }
        go.countDown();
        List<Integer> statuses = new ArrayList<>();
        for (Future<Resp> f : futures) {
            statuses.add(f.get().status());
        }
        pool.shutdown();
        report.observe("HTTP statuses (distinct)", statuses.stream().distinct().toList());
        assertThat(statuses).hasSize(120).containsOnly(201);

        long expectedA = 10_000 - 60 * 7 + 60 * 11;
        long expectedB = 10_000 + 60 * 7 - 60 * 11;
        assertThat(report.query("balances", "SELECT account_id, balance FROM wallet WHERE account_id IN (?, ?) "
                + "ORDER BY account_id", a, b)).extracting(r -> r.get("balance"))
                .containsExactly(expectedA, expectedB);
        assertThat(report.query("transfers per direction",
                "SELECT from_wallet_id, COUNT(*) AS n, SUM(amount) AS total FROM transfer_order "
                        + "WHERE from_wallet_id IN (?, ?) GROUP BY from_wallet_id ORDER BY 1", a, b))
                .extracting(r -> r.get("n")).containsExactly(60L, 60L);
        env.db.rows("SELECT pg_stat_clear_snapshot()");
        long deadlocksAfter = env.db.count(
                "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()");
        report.observe("PostgreSQL deadlock counter before/after", List.of(deadlocksBefore, deadlocksAfter));
        assertThat(deadlocksAfter).isEqualTo(deadlocksBefore);
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-06-failure-writing-second-wallet-rolls-back",
            title = "Failure while writing the second wallet: neither side takes effect",
            injectionPoint = FaultPoints.TRANSFER_WRITING_SECOND_WALLET + " (CRASH)")
    void failureWritingSecondWallet() {
        long a = env.api.createWallet(CLIENT);
        long b = env.api.createWallet(CLIENT);
        fund(a, 2_000);
        fund(b, 50);
        String k = key();

        report.step("Arm CRASH at '" + FaultPoints.TRANSFER_WRITING_SECOND_WALLET
                + "': entries and the source wallet are written, the destination wallet is not");
        env.faults().armCrash(FaultPoints.TRANSFER_WRITING_SECOND_WALLET, 1);
        Resp crashed = transfer(k, a, b, 1_500);
        assertThat(crashed.status()).isEqualTo(500);

        report.step("Nothing took effect on either side");
        assertThat(report.query("after the crash",
                """
                SELECT (SELECT balance FROM wallet WHERE account_id = ?) AS balance_a,
                       (SELECT balance FROM wallet WHERE account_id = ?) AS balance_b,
                       (SELECT COUNT(*) FROM transfer_order WHERE from_wallet_id = ?) AS transfer_orders,
                       (SELECT COUNT(*) FROM ledger_transaction x JOIN ledger_entry e ON e.transaction_id = x.id
                         WHERE x.type = 'TRANSFER' AND e.account_id IN (?, ?)) AS transfer_entries,
                       (SELECT COUNT(*) FROM outbox_event WHERE event_type LIKE 'TRANSFER%'
                           AND wallet_id IN (?, ?)) AS transfer_events
                """, a, b, a, a, b, a, b).get(0))
                .containsEntry("balance_a", 2_000L).containsEntry("balance_b", 50L)
                .containsEntry("transfer_orders", 0L).containsEntry("transfer_entries", 0L)
                .containsEntry("transfer_events", 0L);

        report.step("While the crashed request's idempotency lease is alive, a retry gets 409 REQUEST_IN_PROGRESS");
        Resp early = transfer(k, a, b, 1_500);
        assertThat(early.status()).isEqualTo(409);
        assertThat(early.code()).isEqualTo("REQUEST_IN_PROGRESS");

        report.step("Injected clock +2 minutes (lease expired); the caller retries with the same key: "
                + "the transfer happens once, on both sides");
        env.clock.advance(java.time.Duration.ofMinutes(2));
        Resp retry = transfer(k, a, b, 1_500);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(retry.header("Idempotent-Replay")).isEqualTo("false");
        Resp replay = transfer(k, a, b, 1_500);
        assertThat(replay.status()).isEqualTo(201);
        assertThat(replay.header("Idempotent-Replay")).isEqualTo("true");
        assertThat(report.query("after the retry",
                """
                SELECT (SELECT balance FROM wallet WHERE account_id = ?) AS balance_a,
                       (SELECT balance FROM wallet WHERE account_id = ?) AS balance_b,
                       (SELECT COUNT(*) FROM transfer_order WHERE from_wallet_id = ?) AS transfer_orders,
                       (SELECT COUNT(*) FROM outbox_event WHERE event_type LIKE 'TRANSFER%'
                           AND wallet_id IN (?, ?)) AS transfer_events
                """, a, b, a, a, b).get(0))
                .containsEntry("balance_a", 500L).containsEntry("balance_b", 1_550L)
                .containsEntry("transfer_orders", 1L).containsEntry("transfer_events", 2L);
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-07-transfer-idempotency-and-rejections",
            title = "Transfer: same key replays, changed amount is rejected, insufficient funds writes nothing")
    void idempotencyAndRejections() {
        long a = env.api.createWallet(CLIENT);
        long b = env.api.createWallet(CLIENT);
        fund(a, 500);
        String k = key();

        report.step("Transfer 200 A->B, then the same request with the same key twice more");
        Resp first = transfer(k, a, b, 200);
        assertThat(first.status()).isEqualTo(201);
        for (int i = 0; i < 2; i++) {
            Resp again = transfer(k, a, b, 200);
            assertThat(again.status()).isEqualTo(201);
            assertThat(again.header("Idempotent-Replay")).isEqualTo("true");
            assertThat(again.body().get("transferId").asLong()).isEqualTo(first.body().get("transferId").asLong());
        }

        report.step("Same key, amount changed to 201 -> 422 IDEMPOTENCY_KEY_REUSED");
        Resp changed = transfer(k, a, b, 201);
        assertThat(changed.status()).isEqualTo(422);
        assertThat(changed.code()).isEqualTo("IDEMPOTENCY_KEY_REUSED");

        report.step("Transfer 301 with only 300 left -> 422 INSUFFICIENT_FUNDS, nothing written");
        Resp tooMuch = transfer(key(), a, b, 301);
        assertThat(tooMuch.status()).isEqualTo(422);
        assertThat(tooMuch.code()).isEqualTo("INSUFFICIENT_FUNDS");

        report.step("Transfer to the same wallet -> 400; from a wallet of another caller -> 404");
        assertThat(transfer(key(), a, a, 10).status()).isEqualTo(400);
        assertThat(env.api.post("someone-else", key(), "/api/transfers",
                Map.of("fromWalletId", a, "toWalletId", b, "amount", 10)).status()).isEqualTo(404);

        assertThat(report.query("transfer orders", "SELECT amount FROM transfer_order WHERE from_wallet_id = ?", a))
                .hasSize(1);
        assertThat(report.query("entries of the transfer",
                "SELECT e.account_id, e.direction, e.amount FROM ledger_entry e JOIN ledger_transaction x "
                        + "ON x.id = e.transaction_id WHERE x.type = 'TRANSFER' AND e.account_id IN (?, ?) "
                        + "ORDER BY e.line_no", a, b)).hasSize(2);
        assertThat(env.api.balance(CLIENT, a)).isEqualTo(300);
        assertThat(env.api.balance(CLIENT, b)).isEqualTo(200);
    }
}
