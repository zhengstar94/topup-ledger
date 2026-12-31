package io.topupledger.drills.m1;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.drills.support.Drill;
import io.topupledger.drills.support.DrillBase;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.topup.TopupInquiryJob;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("m1")
class M1RecoveryDrills extends DrillBase {

    private static final Duration UNACKED = Duration.ofSeconds(31);
    private static final Duration ACKED = Duration.ofSeconds(121);

    private int inquiryRound(Duration advance) {
        env.clock.advance(advance);
        return env.bean(TopupInquiryJob.class).runOnce();
    }

    private Map<String, Object> order(long topupId) {
        return env.db.row("SELECT status, needs_inquiry, last_submit_result, last_inquiry_result, resend_count, "
                + "needs_manual_handling FROM topup_order WHERE id = ?", topupId);
    }

    private long processedAttempts(String channel) {
        long n = 0;
        for (JsonNode a : env.simApi.state(channel).get("attempts")) {
            if (a.get("processed").asBoolean()) {
                n++;
            }
        }
        return n;
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-05-channel-accepted-response-lost",
            title = "Channel accepted the order but the response was lost: inquiry recovers, no resend, one posting",
            injectionPoint = "channel scenario: ACCEPT_THEN_DROP_RESPONSE")
    void acceptedButResponseLost() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        env.simApi.scenario(channel, List.of("ACCEPT_THEN_DROP_RESPONSE"), "NORMAL", "NORMAL");

        report.step("Place the top-up; the channel processes it but its HTTP response never arrives (real read timeout)");
        Resp r = env.api.topup(CLIENT, key(), wallet, 8_000, channel);
        assertThat(r.status()).isEqualTo(201);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        assertThat(order(id)).containsEntry("status", "PENDING").containsEntry("needs_inquiry", true)
                .containsEntry("last_submit_result", "NO_ANSWER");
        report.query("after timeout", "SELECT status, needs_inquiry, last_submit_result FROM topup_order WHERE id = ?", id);

        report.step("Advance the injected clock 31 s; inquiry finds the order ACCEPTED at the channel -> no resend");
        assertThat(inquiryRound(UNACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("last_inquiry_result", "ACCEPTED").containsEntry("resend_count", 0)
                .containsEntry("needs_inquiry", false).containsEntry("status", "PENDING");

        report.step("Channel completes the order; its callback is lost too. Advance 121 s; inquiry gets SUCCEEDED");
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(inquiryRound(ACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("status", "SUCCEEDED");

        report.step("The callback finally arrives late -> duplicate, no second posting");
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("DUPLICATE_NOOP");

        assertThat(report.query("postings", "SELECT id FROM ledger_transaction WHERE business_id = ?", ref))
                .hasSize(1);
        report.query("order", "SELECT status, resend_count, last_inquiry_result, channel_txn_id IS NOT NULL AS has_txn_id "
                + "FROM topup_order WHERE id = ?", id);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(8_000);
        JsonNode state = env.simApi.state(channel);
        report.observe("channel-side state", state);
        assertThat(state.get("orders")).hasSize(1);
        assertThat(state.get("attempts")).hasSize(1);
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-06-channel-never-received-request",
            title = "Channel never received the request: inquiry says 'no such order', controlled resend, one posting",
            injectionPoint = "channel scenario: DROP_REQUEST")
    void channelNeverReceived() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        env.simApi.scenario(channel, List.of("DROP_REQUEST"), "NORMAL", "NORMAL");

        report.step("Place the top-up; the request is lost before the channel processes it (real read timeout)");
        Resp r = env.api.topup(CLIENT, key(), wallet, 1_234, channel);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        assertThat(order(id)).containsEntry("status", "PENDING").containsEntry("last_submit_result", "NO_ANSWER");
        assertThat(env.simApi.state(channel).get("orders")).isEmpty();

        report.step("Advance 31 s; inquiry -> explicit NOT_FOUND -> resend #1 with the original merchant_reference");
        assertThat(inquiryRound(UNACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("last_inquiry_result", "NOT_FOUND").containsEntry("resend_count", 1)
                .containsEntry("last_submit_result", "ACCEPTED").containsEntry("status", "PENDING");

        report.step("Channel completes and calls back twice");
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 2)).containsExactly("APPLIED_SUCCEEDED", "DUPLICATE_NOOP");

        assertThat(report.query("postings", "SELECT id FROM ledger_transaction WHERE business_id = ?", ref))
                .hasSize(1);
        report.query("order", "SELECT status, resend_count, last_inquiry_result FROM topup_order WHERE id = ?", id);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(1_234);
        JsonNode state = env.simApi.state(channel);
        report.observe("channel-side state", state);
        assertThat(state.get("orders")).hasSize(1);
        assertThat(state.get("orders").get(0).get("merchantReference").asText()).isEqualTo(ref);
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-07-late-original-resend-first",
            title = "Original request arrives late, the resend arrives first: the channel accepts the reference once",
            injectionPoint = "channel scenario: HOLD_BEFORE_PROCESSING")
    void lateOriginalResendFirst() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        env.simApi.scenario(channel, List.of("HOLD_BEFORE_PROCESSING"), "NORMAL", "NORMAL");

        report.step("Place the top-up; the original request is parked in transit, the ledger times out");
        Resp r = env.api.topup(CLIENT, key(), wallet, 2_000, channel);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        assertThat(order(id)).containsEntry("last_submit_result", "NO_ANSWER");

        report.step("Advance 31 s; inquiry -> NOT_FOUND (original still in transit) -> resend arrives first, accepted");
        assertThat(inquiryRound(UNACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("resend_count", 1).containsEntry("last_submit_result", "ACCEPTED");
        String txnIdFromResend = (String) env.db.row("SELECT channel_txn_id FROM topup_order WHERE id = ?", id)
                .get("channel_txn_id");

        report.step("Release the parked original request; it now reaches the channel after the resend");
        env.simApi.release(channel);
        awaitTrue("late original processed by the channel", () -> processedAttempts(channel) == 2);

        JsonNode state = env.simApi.state(channel);
        report.observe("channel-side state", state);
        assertThat(state.get("orders")).hasSize(1);
        assertThat(state.get("orders").get(0).get("duplicateSubmits").asInt()).isEqualTo(1);
        assertThat(state.get("orders").get(0).get("channelTxnId").asText()).isEqualTo(txnIdFromResend);

        report.step("Channel completes and calls back");
        env.simApi.complete(channel, ref, "SUCCEEDED", null);
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");
        assertThat(report.query("postings", "SELECT id FROM ledger_transaction WHERE business_id = ?", ref))
                .hasSize(1);
        assertThat(env.api.balance(CLIENT, wallet)).isEqualTo(2_000);
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-08-resend-budget-survives-restart",
            title = "Resend counter is persisted across a restart; when exhausted the order stays PENDING and needs manual handling",
            injectionPoint = "channel scenario: DROP_REQUEST (always) + application restart")
    void resendBudgetSurvivesRestart() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        env.simApi.scenario(channel, List.of(), "DROP_REQUEST", "NORMAL");

        report.step("Place the top-up; every request to the channel is lost");
        Resp r = env.api.topup(CLIENT, key(), wallet, 777, channel);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();

        report.step("Inquiry rounds 1 and 2 (clock +31 s each): NOT_FOUND -> resend #1, #2");
        inquiryRound(UNACKED);
        assertThat(order(id)).containsEntry("resend_count", 1);
        inquiryRound(UNACKED);
        assertThat(order(id)).containsEntry("resend_count", 2);
        report.query("before restart", "SELECT status, resend_count, needs_manual_handling FROM topup_order WHERE id = ?", id);

        report.step("Restart the ledger application (new process state, same database)");
        restartApp();
        assertThat(order(id)).containsEntry("resend_count", 2);

        report.step("Round 3 after the restart: resend #3 (the counter continued from 2, it did not reset)");
        inquiryRound(UNACKED);
        assertThat(order(id)).containsEntry("resend_count", 3).containsEntry("needs_manual_handling", false);

        report.step("Round 4: budget exhausted -> no more resends, PENDING + needs manual handling, never FAILED");
        inquiryRound(UNACKED);
        assertThat(order(id)).containsEntry("resend_count", 3).containsEntry("needs_manual_handling", true)
                .containsEntry("status", "PENDING");

        report.step("Round 5: the order is no longer picked up automatically");
        assertThat(inquiryRound(UNACKED)).isZero();

        report.query("final order", "SELECT status, resend_count, needs_manual_handling, last_inquiry_result "
                + "FROM topup_order WHERE id = ?", id);
        JsonNode state = env.simApi.state(channel);
        report.observe("channel-side attempts (1 initial + 3 resends, none processed)", state.get("attempts"));
        assertThat(state.get("attempts")).hasSize(4);
        assertThat(processedAttempts(channel)).isZero();
        assertThat(state.get("orders")).isEmpty();
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", ref)).isZero();
        assertThat(env.api.balance(CLIENT, wallet)).isZero();
        assertThat(env.api.getTopup(CLIENT, id).body().get("needsManualHandling").asBoolean()).isTrue();
    }

    @Test
    @Drill(milestone = "m1", scenario = "m1-13-inquiry-failure-keeps-pending",
            title = "Failed or inconclusive inquiries keep the order PENDING; only a definite terminal answer ends it",
            injectionPoint = "channel scenario: inquiry ERROR / NO_ANSWER")
    void inquiryFailureKeepsPending() {
        String channel = env.newChannel();
        long wallet = env.api.createWallet(CLIENT);
        Resp r = env.api.topup(CLIENT, key(), wallet, 4_321, channel);
        long id = r.body().get("topupId").asLong();
        String ref = r.body().get("merchantReference").asText();
        assertThat(order(id)).containsEntry("last_submit_result", "ACCEPTED");

        report.step("Channel inquiry answers HTTP 500");
        env.simApi.scenario(channel, List.of(), "NORMAL", "ERROR");
        assertThat(inquiryRound(ACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("status", "PENDING").containsEntry("resend_count", 0)
                .containsEntry("last_inquiry_result", "INQUIRY_FAILED:HTTP_500");

        report.step("Channel inquiry does not answer at all (real read timeout)");
        env.simApi.scenario(channel, List.of(), "NORMAL", "NO_ANSWER");
        assertThat(inquiryRound(ACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("status", "PENDING").containsEntry("resend_count", 0)
                .containsEntry("last_inquiry_result", "INQUIRY_FAILED:NO_ANSWER");

        report.step("Inquiry works again and the channel reports a definite FAILED -> order FAILED, no entries");
        env.simApi.scenario(channel, List.of(), "NORMAL", "NORMAL");
        env.simApi.complete(channel, ref, "FAILED", null);
        assertThat(inquiryRound(ACKED)).isEqualTo(1);
        assertThat(order(id)).containsEntry("status", "FAILED");

        report.query("order", "SELECT status, last_inquiry_result, resend_count FROM topup_order WHERE id = ?", id);
        assertThat(report.query("entries", "SELECT id FROM ledger_entry WHERE business_id = ?", ref)).isEmpty();
        assertThat(report.query("outbox", "SELECT id FROM outbox_event WHERE business_id = ?", ref)).isEmpty();
        assertThat(env.api.balance(CLIENT, wallet)).isZero();
    }
}
