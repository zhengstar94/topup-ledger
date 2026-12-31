package io.topupledger.drills.m1;

import static org.assertj.core.api.Assertions.assertThat;

import io.topupledger.common.FaultPoints;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m1")
class M1ConfirmationDrills extends DrillBase {

    private record Order(long wallet, long topupId, String ref, String channel) {}

    private Order newAcceptedOrder(long amount) {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        Resp r = env.api.topup(CLIENT, key(), wallet, amount, channel);
        assertThat(r.status()).isEqualTo(201);
        return new Order(wallet, r.body().get("topupId").asLong(), r.body().get("merchantReference").asText(),
                channel);
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-04-duplicate-channel-confirmation",
            title = "Channel confirms the same success repeatedly (sequentially and concurrently): one posting",
            injectionPoint = "channel scenario: duplicate callback")
    void duplicateConfirmation() throws Exception {
        Order o = newAcceptedOrder(2_500);
        env.simApi.complete(o.channel(), o.ref(), "SUCCEEDED", null);

        report.step("Channel sends the same SUCCEEDED callback 5 times in a row");
        List<String> sequential = env.simApi.callback(o.channel(), o.ref(), 5);
        report.observe("sequential callback results", sequential);
        assertThat(sequential).containsExactly("APPLIED_SUCCEEDED", "DUPLICATE_NOOP", "DUPLICATE_NOOP",
                "DUPLICATE_NOOP", "DUPLICATE_NOOP");

        report.step("Second order: 8 callbacks race each other");
        Order p = newAcceptedOrder(900);
        env.simApi.complete(p.channel(), p.ref(), "SUCCEEDED", null);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<List<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(pool.submit(() -> env.simApi.callback(p.channel(), p.ref(), 1)));
        }
        List<String> concurrent = new ArrayList<>();
        for (Future<List<String>> f : futures) {
            concurrent.addAll(f.get());
        }
        pool.shutdown();
        report.observe("concurrent callback results", concurrent);
        assertThat(concurrent).filteredOn("APPLIED_SUCCEEDED"::equals).hasSize(1);
        assertThat(concurrent).filteredOn("DUPLICATE_NOOP"::equals).hasSize(7);

        assertThat(report.query("postings per order",
                "SELECT business_id, COUNT(*) AS postings FROM ledger_transaction WHERE business_id IN (?, ?) "
                        + "GROUP BY business_id ORDER BY 1", o.ref(), p.ref()))
                .hasSize(2).allSatisfy(row -> assertThat(row.get("postings")).isEqualTo(1L));
        assertThat(report.query("outbox events per order",
                "SELECT business_id, COUNT(*) AS events FROM outbox_event WHERE business_id IN (?, ?) "
                        + "GROUP BY business_id ORDER BY 1", o.ref(), p.ref()))
                .hasSize(2).allSatisfy(row -> assertThat(row.get("events")).isEqualTo(1L));
        assertThat(env.api.balance(CLIENT, o.wallet())).isEqualTo(2_500);
        assertThat(env.api.balance(CLIENT, p.wallet())).isEqualTo(900);
        assertThat(report.query("exception records for these orders",
                "SELECT id FROM exception_record WHERE business_id IN (?, ?)", o.ref(), p.ref())).isEmpty();
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-09-first-confirmation-amount-mismatch",
            title = "First confirmation carries a different amount: no posting, stays PENDING, one CHANNEL_CONFLICT",
            injectionPoint = "channel scenario: amount mismatch")
    void firstConfirmationAmountMismatch() {
        Order o = newAcceptedOrder(4_000);

        report.step("Channel reports SUCCEEDED with amount 3999 for an order of 4000, three times");
        List<String> results = env.simApi.callback(o.channel(), o.ref(), "SUCCEEDED", 3_999L, null, null, 3);
        report.observe("callback results", results);
        assertThat(results).containsOnly("CONFLICT_RECORDED");

        assertThat(report.query("order", "SELECT status, amount, confirmation_received_at FROM topup_order "
                + "WHERE id = ?", o.topupId())).first()
                .satisfies(row -> {
                    assertThat(row.get("status")).isEqualTo("PENDING");
                    assertThat(row.get("confirmation_received_at")).isNull();
                });
        assertThat(report.query("postings", "SELECT id FROM ledger_transaction WHERE business_id = ?", o.ref()))
                .isEmpty();
        assertThat(report.query("outbox", "SELECT id FROM outbox_event WHERE business_id = ?", o.ref())).isEmpty();
        assertThat(report.query("exception records",
                "SELECT type, fingerprint, detail FROM exception_record WHERE business_id = ?", o.ref()))
                .hasSize(1).first().satisfies(row -> assertThat(row.get("type")).isEqualTo("CHANNEL_CONFLICT"));
        assertThat(env.api.balance(CLIENT, o.wallet())).isZero();
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-10-contradictory-result-after-terminal",
            title = "After a terminal state, contradictory results change nothing and are recorded once each",
            injectionPoint = "channel scenario: contradictory terminal state")
    void contradictoryAfterTerminal() {
        Order o = newAcceptedOrder(6_000);
        env.simApi.complete(o.channel(), o.ref(), "SUCCEEDED", null);
        assertThat(env.simApi.callback(o.channel(), o.ref(), 1)).containsExactly("APPLIED_SUCCEEDED");
        var before = env.db.row("SELECT status, amount, channel_txn_id, channel_completed_at, "
                + "confirmation_received_at FROM topup_order WHERE id = ?", o.topupId());
        long entriesBefore = env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", o.ref());

        report.step("Already SUCCEEDED; channel now reports FAILED, twice");
        assertThat(env.simApi.callback(o.channel(), o.ref(), "FAILED", null, null, null, 2))
                .containsExactly("CONFLICT_RECORDED", "CONFLICT_RECORDED");
        report.step("Channel reports SUCCEEDED again but with amount 6001, twice");
        assertThat(env.simApi.callback(o.channel(), o.ref(), "SUCCEEDED", 6_001L, null, null, 2))
                .containsExactly("CONFLICT_RECORDED", "CONFLICT_RECORDED");
        report.step("Channel repeats the original SUCCEEDED/6000 -> normal duplicate");
        assertThat(env.simApi.callback(o.channel(), o.ref(), 1)).containsExactly("DUPLICATE_NOOP");

        var after = env.db.row("SELECT status, amount, channel_txn_id, channel_completed_at, "
                + "confirmation_received_at FROM topup_order WHERE id = ?", o.topupId());
        assertThat(after).isEqualTo(before);
        report.observe("order row unchanged", String.valueOf(after));
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", o.ref()))
                .isEqualTo(entriesBefore).isEqualTo(2);
        assertThat(env.api.balance(CLIENT, o.wallet())).isEqualTo(6_000);
        assertThat(report.query("exception records (one per distinct conflict)",
                "SELECT type, fingerprint FROM exception_record WHERE business_id = ? ORDER BY fingerprint", o.ref()))
                .extracting(row -> row.get("fingerprint")).containsExactly("FAILED|6000", "SUCCEEDED|6001");
        assertThat(report.query("outbox events", "SELECT event_type FROM outbox_event WHERE business_id = ?",
                o.ref())).hasSize(1);

        report.step("Other direction: an order that FAILED first, then the channel claims SUCCEEDED");
        Order f = newAcceptedOrder(1_500);
        env.simApi.complete(f.channel(), f.ref(), "FAILED", null);
        assertThat(env.simApi.callback(f.channel(), f.ref(), 1)).containsExactly("APPLIED_FAILED");
        assertThat(env.simApi.callback(f.channel(), f.ref(), "SUCCEEDED", null, null, null, 2))
                .containsExactly("CONFLICT_RECORDED", "CONFLICT_RECORDED");
        assertThat(report.query("failed order", "SELECT status FROM topup_order WHERE id = ?", f.topupId()))
                .first().satisfies(row -> assertThat(row.get("status")).isEqualTo("FAILED"));
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_entry WHERE business_id = ?", f.ref())).isZero();
        assertThat(env.db.count("SELECT COUNT(*) FROM exception_record WHERE business_id = ?", f.ref()))
                .isEqualTo(1);
        assertThat(env.api.balance(CLIENT, f.wallet())).isZero();
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-12-confirmation-transaction-is-atomic",
            title = "Crash inside the confirmation transaction rolls back state, entries, balance and outbox together",
            injectionPoint = FaultPoints.TOPUP_CONFIRM_AFTER_LEDGER_BEFORE_OUTBOX + " and "
                    + FaultPoints.TOPUP_CONFIRM_BEFORE_COMMIT + " (CRASH)")
    void confirmationIsAtomic() {
        for (String point : List.of(FaultPoints.TOPUP_CONFIRM_AFTER_LEDGER_BEFORE_OUTBOX,
                FaultPoints.TOPUP_CONFIRM_BEFORE_COMMIT)) {
            Order o = newAcceptedOrder(3_300);
            env.simApi.complete(o.channel(), o.ref(), "SUCCEEDED", null);

            report.step("Arm CRASH at '" + point + "' and deliver the success callback");
            env.faults().armCrash(point, 1);
            List<String> crashed = env.simApi.callback(o.channel(), o.ref(), 1);
            assertThat(crashed).containsExactly("HTTP_500");

            report.step("Nothing of the transaction is visible: order PENDING, no entries, balance 0, no outbox row");
            assertThat(report.query("after crash at " + point,
                    """
                    SELECT o.status,
                           (SELECT COUNT(*) FROM ledger_transaction t WHERE t.business_id = o.merchant_reference) AS postings,
                           (SELECT COUNT(*) FROM ledger_entry e WHERE e.business_id = o.merchant_reference) AS entries,
                           (SELECT COUNT(*) FROM outbox_event x WHERE x.business_id = o.merchant_reference) AS outbox,
                           (SELECT balance FROM wallet w WHERE w.account_id = o.wallet_id) AS balance
                      FROM topup_order o WHERE o.id = ?
                    """, o.topupId())).first().satisfies(row -> {
                        assertThat(row.get("status")).isEqualTo("PENDING");
                        assertThat(row.get("postings")).isEqualTo(0L);
                        assertThat(row.get("entries")).isEqualTo(0L);
                        assertThat(row.get("outbox")).isEqualTo(0L);
                        assertThat(row.get("balance")).isEqualTo(0L);
                    });

            report.step("Channel redelivers the callback: everything commits together, exactly once");
            assertThat(env.simApi.callback(o.channel(), o.ref(), 2))
                    .containsExactly("APPLIED_SUCCEEDED", "DUPLICATE_NOOP");
            assertThat(report.query("after redelivery (" + point + ")",
                    """
                    SELECT o.status,
                           (SELECT COUNT(*) FROM ledger_transaction t WHERE t.business_id = o.merchant_reference) AS postings,
                           (SELECT COUNT(*) FROM ledger_entry e WHERE e.business_id = o.merchant_reference) AS entries,
                           (SELECT COUNT(*) FROM outbox_event x WHERE x.business_id = o.merchant_reference) AS outbox,
                           (SELECT balance FROM wallet w WHERE w.account_id = o.wallet_id) AS balance
                      FROM topup_order o WHERE o.id = ?
                    """, o.topupId())).first().satisfies(row -> {
                        assertThat(row.get("status")).isEqualTo("SUCCEEDED");
                        assertThat(row.get("postings")).isEqualTo(1L);
                        assertThat(row.get("entries")).isEqualTo(2L);
                        assertThat(row.get("outbox")).isEqualTo(1L);
                        assertThat(row.get("balance")).isEqualTo(3_300L);
                    });
        }
    }
}
