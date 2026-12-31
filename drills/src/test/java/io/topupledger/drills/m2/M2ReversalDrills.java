package io.topupledger.drills.m2;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m2")
class M2ReversalDrills extends DrillBase {

    private Resp reverse(String key, long topupId) {
        return env.api.post(CLIENT, key, "/api/topups/" + topupId + "/reversals", null);
    }

    private Resp retry(long reversalId) {
        return env.api.post(CLIENT, null, "/api/ops/reversals/" + reversalId + "/retry", null);
    }

    private Map<String, Object> facts(FundedTopup t) {
        return env.db.row(
                """
                SELECT (SELECT COUNT(*) FROM reversal_order r WHERE r.topup_id = o.id) AS reversal_orders,
                       (SELECT COUNT(*) FROM ledger_transaction x WHERE x.type = 'REVERSAL'
                           AND x.origin_business_id = o.merchant_reference) AS reversal_postings,
                       (SELECT COUNT(*) FROM ledger_entry e JOIN ledger_transaction x ON x.id = e.transaction_id
                         WHERE x.type = 'REVERSAL' AND x.origin_business_id = o.merchant_reference) AS reversal_entries,
                       (SELECT COUNT(*) FROM outbox_event b WHERE b.business_id = o.merchant_reference
                           AND b.event_type = 'TOPUP_REVERSED') AS reversal_events,
                       (SELECT COUNT(*) FROM exception_record x JOIN reversal_order r
                           ON r.reversal_reference = x.business_id WHERE r.topup_id = o.id) AS exceptions,
                       (SELECT balance FROM wallet w WHERE w.account_id = o.wallet_id) AS balance
                  FROM topup_order o WHERE o.id = ?
                """, t.topupId());
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-01-duplicate-reversal-refunds-once",
            title = "Repeated and concurrent reversals of one top-up take the money back exactly once")
    void duplicateReversal() throws Exception {
        long wallet = env.api.createWallet(CLIENT);
        FundedTopup t = fund(wallet, 5_000);
        fund(wallet, 5_000);

        report.step("Reverse the first top-up (5000 of 10000)");
        String k = key();
        Resp first = reverse(k, t.topupId());
        assertThat(first.status()).isEqualTo(201);
        assertThat(first.body().get("status").asText()).isEqualTo("SUCCEEDED");
        long reversalId = first.body().get("reversalId").asLong();

        report.step("Same Idempotency-Key again -> stored answer replayed");
        Resp replay = reverse(k, t.topupId());
        assertThat(replay.status()).isEqualTo(201);
        assertThat(replay.header("Idempotent-Replay")).isEqualTo("true");
        assertThat(replay.body().get("reversalId").asLong()).isEqualTo(reversalId);

        report.step("A different key for the same top-up -> 409 REVERSAL_ALREADY_EXISTS");
        Resp other = reverse(key(), t.topupId());
        assertThat(other.status()).isEqualTo(409);
        assertThat(other.code()).isEqualTo("REVERSAL_ALREADY_EXISTS");

        report.step("Operator retry of an already successful reversal -> unchanged");
        Resp again = retry(reversalId);
        assertThat(again.status()).isEqualTo(200);
        assertThat(again.body().get("status").asText()).isEqualTo("SUCCEEDED");

        report.step("Second top-up of another wallet: 8 reversal requests with 8 different keys race");
        long wallet2 = env.api.createWallet(CLIENT);
        FundedTopup t2 = fund(wallet2, 3_000);
        fund(wallet2, 9_000);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Resp>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> reverse(key(), t2.topupId())));
        }
        List<String> outcomes = new ArrayList<>();
        for (Future<Resp> f : futures) {
            Resp r = f.get();
            outcomes.add(r.status() == 201 ? "201" : r.status() + "/" + r.code());
        }
        pool.shutdown();
        report.observe("racing reversal outcomes", outcomes);
        assertThat(outcomes).filteredOn("201"::equals).hasSize(1);
        assertThat(outcomes).filteredOn("409/REVERSAL_ALREADY_EXISTS"::equals).hasSize(7);

        for (FundedTopup x : List.of(t, t2)) {
            Map<String, Object> f = facts(x);
            report.observe("facts for " + x.ref(), String.valueOf(f));
            assertThat(f).containsEntry("reversal_orders", 1L).containsEntry("reversal_postings", 1L)
                    .containsEntry("reversal_entries", 2L).containsEntry("reversal_events", 1L)
                    .containsEntry("exceptions", 0L);
        }
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(5_000);
        assertThat(env.api.balance(CLIENT, wallet2)).isEqualTo(9_000);
        report.query("reversal entries", "SELECT e.direction, a.type AS account_type, e.amount FROM ledger_entry e "
                + "JOIN ledger_transaction x ON x.id = e.transaction_id JOIN account a ON a.id = e.account_id "
                + "WHERE x.type = 'REVERSAL' AND x.origin_business_id = ? ORDER BY e.line_no", t.ref());
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-02-reversal-insufficient-funds",
            title = "Reversal without enough balance parks as PENDING_INSUFFICIENT_FUNDS; operator retry posts it once after funds return")
    void insufficientFunds() {
        long wallet = env.api.createWallet(CLIENT);
        long other = env.api.createWallet(CLIENT);
        FundedTopup t = fund(wallet, 1_000);

        report.step("Spend 600 of the 1000 by transferring it to another wallet");
        Resp spend = env.api.post(CLIENT, key(), "/api/transfers",
                Map.of("fromWalletId", wallet, "toWalletId", other, "amount", 600));
        assertThat(spend.status()).isEqualTo(201);

        report.step("Reverse the 1000 top-up with only 400 available -> PENDING_INSUFFICIENT_FUNDS, no entries");
        Resp r = reverse(key(), t.topupId());
        assertThat(r.status()).isEqualTo(201);
        assertThat(r.body().get("status").asText()).isEqualTo("PENDING_INSUFFICIENT_FUNDS");
        long reversalId = r.body().get("reversalId").asLong();
        assertThat(facts(t)).containsEntry("reversal_postings", 0L).containsEntry("reversal_entries", 0L)
                .containsEntry("reversal_events", 0L).containsEntry("exceptions", 1L).containsEntry("balance", 400L);
        report.observe("after first attempt", String.valueOf(facts(t)));

        report.step("Operator retries three times while the balance is still 400 -> still pending, still one exception");
        for (int i = 0; i < 3; i++) {
            Resp again = retry(reversalId);
            assertThat(again.status()).isEqualTo(200);
            assertThat(again.body().get("status").asText()).isEqualTo("PENDING_INSUFFICIENT_FUNDS");
        }
        assertThat(facts(t)).containsEntry("reversal_postings", 0L).containsEntry("exceptions", 1L)
                .containsEntry("balance", 400L);
        report.query("exception records", "SELECT x.type, x.fingerprint FROM exception_record x "
                + "JOIN reversal_order r ON r.reversal_reference = x.business_id WHERE r.id = ?", reversalId);

        report.step("Funds return: the other wallet sends the 600 back");
        assertThat(env.api.post(CLIENT, key(), "/api/transfers",
                Map.of("fromWalletId", other, "toWalletId", wallet, "amount", 600)).status()).isEqualTo(201);

        report.step("Operator retries twice -> the first posts the full reversal, the second changes nothing");
        Resp ok = retry(reversalId);
        assertThat(ok.body().get("status").asText()).isEqualTo("SUCCEEDED");
        Resp noop = retry(reversalId);
        assertThat(noop.body().get("status").asText()).isEqualTo("SUCCEEDED");

        Map<String, Object> f = facts(t);
        report.observe("final facts", String.valueOf(f));
        assertThat(f).containsEntry("reversal_orders", 1L).containsEntry("reversal_postings", 1L)
                .containsEntry("reversal_entries", 2L).containsEntry("reversal_events", 1L)
                .containsEntry("exceptions", 1L).containsEntry("balance", 0L);
        report.query("reversal order", "SELECT status, retry_count, amount FROM reversal_order WHERE id = ?",
                reversalId);
    }

    @Test
    @Drill(milestone = "m2", scenario = "m2-03-only-succeeded-topups-are-reversible",
            title = "PENDING and FAILED top-ups cannot be reversed; nothing is written")
    void onlySucceededReversible() {
        long wallet = env.api.createWallet(CLIENT);
        String channel = env.newChannel();

        report.step("A top-up that is still PENDING -> 422 TOPUP_NOT_REVERSIBLE");
        Resp pending = env.api.topup(CLIENT, key(), wallet, 700, channel);
        Resp r1 = reverse(key(), pending.body().get("topupId").asLong());
        assertThat(r1.status()).isEqualTo(422);
        assertThat(r1.code()).isEqualTo("TOPUP_NOT_REVERSIBLE");

        report.step("A top-up the channel FAILED -> 422 TOPUP_NOT_REVERSIBLE");
        Resp failed = env.api.topup(CLIENT, key(), wallet, 800, channel);
        String ref = failed.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "FAILED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_FAILED");
        Resp r2 = reverse(key(), failed.body().get("topupId").asLong());
        assertThat(r2.status()).isEqualTo(422);
        assertThat(r2.code()).isEqualTo("TOPUP_NOT_REVERSIBLE");

        report.step("Another caller's top-up is not visible -> 404");
        FundedTopup mine = fund(wallet, 100);
        Resp foreign = env.api.post("someone-else", key(), "/api/topups/" + mine.topupId() + "/reversals", null);
        assertThat(foreign.status()).isEqualTo(404);

        assertThat(report.query("reversal orders for this wallet",
                "SELECT id FROM reversal_order WHERE wallet_id = ?", wallet)).isEmpty();
        assertThat(report.query("reversal postings for this wallet",
                "SELECT x.id FROM ledger_transaction x JOIN ledger_entry e ON e.transaction_id = x.id "
                        + "WHERE x.type = 'REVERSAL' AND e.account_id = ?", wallet)).isEmpty();
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(100);
    }
}
