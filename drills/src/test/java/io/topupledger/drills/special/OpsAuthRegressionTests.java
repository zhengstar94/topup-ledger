package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.topupledger.LedgerApplication;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.GlobalLedgerAudit;
import io.topupledger.drills.support.Http.Resp;
import io.topupledger.topup.TopupInquiryJob;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * Security Stage 2 regressions: minimal operator Bearer authentication and anti-spoofing identity
 * binding on /api/ops/** write endpoints while keeping read-only GET endpoints and console.html public.
 */
@Tag("ops-auth-regression")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OpsAuthRegressionTests {

    private static final String CLIENT = "ops-auth-client";
    private static final String OP_A = "operator-a";
    private static final String OP_B = "operator-b";
    private static final String MAKER = "maker-alice";
    private static final String CHECKER = "checker-bob";

    private static final String TOKEN_OP_A = envOrDefault(
            "LEDGER_OPS_TOKEN_OPERATOR_A", "local-demo-ops-token-operator-a-0001");
    private static final String TOKEN_OP_B = envOrDefault(
            "LEDGER_OPS_TOKEN_OPERATOR_B", "local-demo-ops-token-operator-b-0002");
    private static final String TOKEN_MAKER = envOrDefault(
            "LEDGER_OPS_TOKEN_MAKER_ALICE", "local-demo-ops-token-maker-alice-0003");
    private static final String TOKEN_CHECKER = envOrDefault(
            "LEDGER_OPS_TOKEN_CHECKER_BOB", "local-demo-ops-token-checker-bob-0004");

    private static final Duration UNACKED = Duration.ofSeconds(31);

    private static DrillEnv env;

    @BeforeAll
    static void start() {
        env = DrillEnv.start();
        System.out.println("OPS_AUTH_REGRESSION_DB=" + env.db.database());
    }

    @AfterAll
    static void stop() {
        if (env != null) {
            env.close();
        }
    }

    @Test
    @Order(1)
    void unauthenticatedAndInvalidTokenRejectedOnAllOpsWriteEndpoints() {
        ManualTodo todo = prepareManualTodo("SUCCEEDED");
        long batchId = prepareReconciliationBatch();
        long caseId = firstCaseId(batchId);
        UUID fakeEventId = UUID.randomUUID();
        long fakeReversalId = 999_999L;

        // Every /api/ops/** write surface must reject missing Authorization, non-Bearer, and invalid Bearer token.
        List<WriteTarget> targets = List.of(
                new WriteTarget("POST", "/api/ops/topups/" + todo.topupId + "/manual-resolutions",
                        Map.of("targetStatus", "SUCCEEDED", "evidenceRef", "ev-1", "reason", "unauth")),
                new WriteTarget("POST", "/api/ops/topups/" + todo.topupId + "/manual-resolutions/1/approve",
                        Map.of("expectedVersion", 1L)),
                new WriteTarget("POST", "/api/ops/reconciliation/batches",
                        Map.of("channel", todo.channel, "settlementDay", currentDay().toString())),
                new WriteTarget("POST", "/api/ops/reconciliation/batches/" + batchId + "/rejudge", null),
                new WriteTarget("POST", "/api/ops/reconciliation/cases/" + caseId + "/claim",
                        Map.of("expectedVersion", 1L)),
                new WriteTarget("POST", "/api/ops/outbox/" + fakeEventId + "/replay", null),
                new WriteTarget("POST", "/api/ops/reversals/" + fakeReversalId + "/retry", null));

        for (WriteTarget target : targets) {
            // 1) Missing Authorization header
            Resp missing = env.api.http().send(target.method, target.path,
                    Map.of("X-Client-Id", CLIENT), target.body);
            assertThat(missing.status()).as("missing auth on %s %s: %s", target.method, target.path, missing.raw())
                    .isEqualTo(401);
            assertThat(missing.code()).isEqualTo("OPS_AUTH_REQUIRED");

            // 2) Non-Bearer Authorization header
            Resp nonBearer = env.api.http().send(target.method, target.path,
                    Map.of("X-Client-Id", CLIENT, "Authorization", "Basic dXNlcjpwYXNz"), target.body);
            assertThat(nonBearer.status()).as("non-bearer on %s %s: %s", target.method, target.path, nonBearer.raw())
                    .isEqualTo(401);
            assertThat(nonBearer.code()).isEqualTo("OPS_AUTH_REQUIRED");

            // 3) Invalid Bearer token
            Resp invalid = env.api.http().send(target.method, target.path,
                    Map.of("X-Client-Id", CLIENT, "Authorization", "Bearer wrong-operator-token-00000000"), target.body);
            assertThat(invalid.status()).as("invalid token on %s %s: %s", target.method, target.path, invalid.raw())
                    .isEqualTo(401);
            assertThat(invalid.code()).isEqualTo("OPS_AUTH_INVALID");
        }

        // Zero side effects: manual todo still PENDING with 0 ledger transactions, case still OPEN
        assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(0L);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref))
                .isEqualTo(0L);
        assertThat(env.db.row("SELECT case_status FROM recon_case WHERE id = ?", caseId).get("case_status"))
                .isEqualTo("OPEN");
        assertAudit();
        System.out.println("OPS_AUTH_OBS unauth_and_invalid_rejected targets=" + targets.size());
    }

    @Test
    @Order(2)
    void spoofedOperatorHeaderRejectedOnManualResolutionAndCaseApprove() {
        // 1) Manual resolution: maker-alice proposes, then tries to approve with maker token + spoofed X-Operator-Id: checker-bob
        ManualTodo todo = prepareManualTodo("SUCCEEDED");
        Resp proposed = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions",
                bearerHeaders(TOKEN_MAKER, null),
                Map.of("targetStatus", "SUCCEEDED", "evidenceRef", "ticket-spoof-1", "reason", "channel ok"));
        assertThat(proposed.status()).as("propose: %s", proposed.raw()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long version = proposed.body().get("version").asLong();

        Resp spoofedApprove = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions/" + proposalId + "/approve",
                bearerHeaders(TOKEN_MAKER, CHECKER),
                Map.of("expectedVersion", version));
        assertThat(spoofedApprove.status()).as("spoofed manual approve: %s", spoofedApprove.raw()).isEqualTo(403);
        assertThat(spoofedApprove.code()).isEqualTo("OPERATOR_IDENTITY_MISMATCH");

        assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(0L);
        assertThat(env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", todo.ref))
                .isEqualTo(0L);

        // 2) Reconciliation case: operator-a claims & proposes, then tries to approve with op-a token + spoofed X-Operator-Id: operator-b
        long batchId = prepareReconciliationBatch();
        long caseId = firstCaseId(batchId);
        Resp claimed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/claim",
                bearerHeaders(TOKEN_OP_A, null), Map.of("expectedVersion", 1L));
        assertThat(claimed.status()).isEqualTo(200);
        long cv = claimed.body().get("version").asLong();

        Resp caseProposed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/proposals",
                bearerHeaders(TOKEN_OP_A, null),
                Map.of("expectedVersion", cv, "classificationCode", "EXTERNAL_WRITE_OFF",
                        "evidenceReference", "EXT-SPOOF-1", "conclusion", "verified"));
        assertThat(caseProposed.status()).isEqualTo(200);
        cv = caseProposed.body().get("version").asLong();

        Resp spoofedCaseApprove = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/approve",
                bearerHeaders(TOKEN_OP_A, OP_B), Map.of("expectedVersion", cv));
        assertThat(spoofedCaseApprove.status()).as("spoofed case approve: %s", spoofedCaseApprove.raw()).isEqualTo(403);
        assertThat(spoofedCaseApprove.code()).isEqualTo("OPERATOR_IDENTITY_MISMATCH");
        assertThat(env.db.row("SELECT case_status FROM recon_case WHERE id = ?", caseId).get("case_status"))
                .isEqualTo("PENDING_APPROVAL");
        assertAudit();
        System.out.println("OPS_AUTH_OBS spoofed_header_rejected proposalId=" + proposalId + " caseId=" + caseId);
    }

    @Test
    @Order(3)
    void selfApprovalWithOwnTokenStillReturnsSelfApprovalForbidden() {
        // 1) Manual resolution self-approval without X-Operator-Id
        ManualTodo todo = prepareManualTodo("SUCCEEDED");
        Resp proposed = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions",
                bearerHeaders(TOKEN_MAKER, null),
                Map.of("targetStatus", "SUCCEEDED", "evidenceRef", "ticket-self-1", "reason", "channel ok"));
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long version = proposed.body().get("version").asLong();

        Resp selfApprove = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions/" + proposalId + "/approve",
                bearerHeaders(TOKEN_MAKER, null),
                Map.of("expectedVersion", version));
        assertThat(selfApprove.status()).as("manual self-approve: %s", selfApprove.raw()).isEqualTo(403);
        assertThat(selfApprove.code()).isEqualTo("SELF_APPROVAL_FORBIDDEN");
        assertThat(orderStatus(todo.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(0L);

        // 2) Reconciliation case self-approval without X-Operator-Id
        long batchId = prepareReconciliationBatch();
        long caseId = firstCaseId(batchId);
        Resp claimed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/claim",
                bearerHeaders(TOKEN_OP_A, null), Map.of("expectedVersion", 1L));
        assertThat(claimed.status()).isEqualTo(200);
        long cv = claimed.body().get("version").asLong();

        Resp caseProposed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/proposals",
                bearerHeaders(TOKEN_OP_A, null),
                Map.of("expectedVersion", cv, "classificationCode", "EXTERNAL_WRITE_OFF",
                        "evidenceReference", "EXT-SELF-1", "conclusion", "verified"));
        assertThat(caseProposed.status()).isEqualTo(200);
        cv = caseProposed.body().get("version").asLong();

        Resp caseSelfApprove = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/approve",
                bearerHeaders(TOKEN_OP_A, null), Map.of("expectedVersion", cv));
        assertThat(caseSelfApprove.status()).as("case self-approve: %s", caseSelfApprove.raw()).isEqualTo(403);
        assertThat(caseSelfApprove.code()).isEqualTo("SELF_APPROVAL_FORBIDDEN");
        assertAudit();
        System.out.println("OPS_AUTH_OBS self_approval_forbidden proposalId=" + proposalId + " caseId=" + caseId);
    }

    @Test
    @Order(4)
    void validDualControlWithoutOperatorHeaderBindsServerDerivedIdentitiesAndPassesAudit() {
        // 1) Manual resolution: Bearer token only (no X-Operator-Id header)
        ManualTodo todo = prepareManualTodo("SUCCEEDED");
        Resp proposed = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions",
                bearerHeaders(TOKEN_MAKER, null),
                Map.of("targetStatus", "SUCCEEDED", "evidenceRef", "ticket-valid-1", "reason", "channel ok"));
        assertThat(proposed.status()).isEqualTo(201);
        long proposalId = proposed.body().get("id").asLong();
        long version = proposed.body().get("version").asLong();

        Resp approved = env.api.http().send("POST",
                "/api/ops/topups/" + todo.topupId + "/manual-resolutions/" + proposalId + "/approve",
                bearerHeaders(TOKEN_CHECKER, null),
                Map.of("expectedVersion", version));
        assertThat(approved.status()).as("manual approve: %s", approved.raw()).isEqualTo(200);
        assertThat(approved.body().get("status").asText()).isEqualTo("APPROVED");
        assertThat(orderStatus(todo.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, todo.walletId)).isEqualTo(todo.amount);

        Map<String, Object> resRow = env.db.row(
                "SELECT maker_id, checker_id FROM topup_manual_resolution WHERE id = ?", proposalId);
        assertThat(resRow).containsEntry("maker_id", MAKER).containsEntry("checker_id", CHECKER);

        // 2) Reconciliation case: Bearer token only (no X-Operator-Id header)
        long batchId = prepareReconciliationBatch();
        long caseId = firstCaseId(batchId);
        Resp claimed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/claim",
                bearerHeaders(TOKEN_OP_A, null), Map.of("expectedVersion", 1L));
        assertThat(claimed.status()).isEqualTo(200);
        long cv = claimed.body().get("version").asLong();

        Resp caseProposed = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/proposals",
                bearerHeaders(TOKEN_OP_A, null),
                Map.of("expectedVersion", cv, "classificationCode", "EXTERNAL_WRITE_OFF",
                        "evidenceReference", "EXT-VALID-1", "conclusion", "verified"));
        assertThat(caseProposed.status()).isEqualTo(200);
        cv = caseProposed.body().get("version").asLong();

        Resp caseApproved = env.api.http().send("POST", "/api/ops/reconciliation/cases/" + caseId + "/approve",
                bearerHeaders(TOKEN_OP_B, null), Map.of("expectedVersion", cv));
        assertThat(caseApproved.status()).isEqualTo(200);
        assertThat(caseApproved.body().get("caseStatus").asText()).isEqualTo("RESOLVED_CLOSED");

        Map<String, Object> caseRow = env.db.row(
                "SELECT resolution_maker_id, checker_id FROM recon_case WHERE id = ?", caseId);
        assertThat(caseRow).containsEntry("resolution_maker_id", OP_A).containsEntry("checker_id", OP_B);

        assertAudit();
        System.out.println("OPS_AUTH_OBS dual_control_server_bound proposalId=" + proposalId + " caseId=" + caseId);
    }

    @Test
    @Order(5)
    void readOnlyOpsEndpointsAndConsoleRemainPubliclyAccessible() {
        long walletId = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        Resp topup = env.api.topup(CLIENT, "ops-ro-" + UUID.randomUUID(), walletId, 1_500L, channel);
        assertThat(topup.status()).isEqualTo(201);
        String ref = topup.body().get("merchantReference").asText();

        // No Authorization header on read-only GET endpoints and console.html
        assertThat(env.api.http().send("GET", "/api/ops/metrics", Map.of(), null).status()).isEqualTo(200);
        assertThat(env.api.http().send("GET", "/api/ops/trace/" + ref, Map.of("X-Client-Id", CLIENT), null).status())
                .isEqualTo(200);
        assertThat(env.api.http().send("GET", "/api/ops/reconciliation/batches",
                Map.of("X-Client-Id", CLIENT), null).status()).isEqualTo(200);
        assertThat(env.api.http().send("GET", "/console.html", Map.of(), null).status()).isEqualTo(200);

        System.out.println("OPS_AUTH_OBS readonly_ops_and_console_public_200 ref=" + ref);
    }

    @Test
    @Order(6)
    void startupRejectsInvalidOpsAuthConfiguration() {
        // 1) Empty token map when enabled=true (direct constructor + Spring startup with blank token)
        assertThatThrownBy(() -> new io.topupledger.common.LedgerProperties.OpsAuth(true, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> startLedgerAppWith(List.of(
                "--ledger.ops-auth.enabled=true",
                "--ledger.ops-auth.tokens[operator-a]=")))
                .isInstanceOf(Exception.class);

        // 2) Short token (< 16 UTF-8 bytes)
        assertThatThrownBy(() -> startLedgerAppWith(List.of(
                "--ledger.ops-auth.enabled=true",
                "--ledger.ops-auth.tokens[operator-a]=short-15-bytes!")))
                .isInstanceOf(Exception.class);

        // 3) Duplicate token mapped to two different operatorIds
        assertThatThrownBy(() -> startLedgerAppWith(List.of(
                "--ledger.ops-auth.enabled=true",
                "--ledger.ops-auth.tokens[operator-a]=shared-duplicate-token-123456",
                "--ledger.ops-auth.tokens[operator-b]=shared-duplicate-token-123456")))
                .isInstanceOf(Exception.class);

        // 4) Invalid operatorId format
        assertThatThrownBy(() -> startLedgerAppWith(List.of(
                "--ledger.ops-auth.enabled=true",
                "--ledger.ops-auth.tokens[bad operator!]=valid-token-at-least-16-bytes")))
                .isInstanceOf(Exception.class);

        System.out.println("OPS_AUTH_OBS startup_validation_rejected_all_4_invalid_configs");
    }

    private void startLedgerAppWith(List<String> extraArgs) {
        List<String> args = new java.util.ArrayList<>(List.of(
                "--server.port=0",
                "--spring.datasource.url=" + DrillConfig.jdbcUrl(env.db.database()),
                "--spring.datasource.username=" + DrillConfig.APP_USER,
                "--spring.datasource.password=" + DrillConfig.APP_PASSWORD,
                "--ledger.recon-datasource.username=" + DrillConfig.RECON_USER,
                "--ledger.recon-datasource.password=" + DrillConfig.RECON_PASSWORD,
                "--spring.flyway.user=" + DrillConfig.MIGRATOR_USER,
                "--spring.flyway.password=" + DrillConfig.MIGRATOR_PASSWORD,
                "--ledger.kafka.enabled=false"));
        args.addAll(extraArgs);
        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(LedgerApplication.class)
                .profiles("drill")
                .run(args.toArray(String[]::new))) {
            assertThat(ctx.isActive()).isTrue();
        }
    }

    private record WriteTarget(String method, String path, Object body) {}

    private record ManualTodo(long walletId, long topupId, String channel, String ref, long amount) {}

    private ManualTodo prepareManualTodo(String channelTerminalStatus) {
        long walletId = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        long amount = 3_200L;
        env.simApi.scenario(channel, List.of("HOLD_BEFORE_PROCESSING"), "DROP_REQUEST", "NORMAL");

        Resp topup = env.api.topup(CLIENT, "ops-auth-" + UUID.randomUUID(), walletId, amount, channel);
        assertThat(topup.status()).isEqualTo(201);
        long topupId = topup.body().get("topupId").asLong();
        String ref = topup.body().get("merchantReference").asText();

        TopupInquiryJob job = env.bean(TopupInquiryJob.class);
        for (int i = 0; i < 4; i++) {
            env.clock.advance(UNACKED);
            job.runOnce();
        }
        assertThat(env.db.row("SELECT needs_manual_handling FROM topup_order WHERE id = ?", topupId)
                .get("needs_manual_handling")).isEqualTo(true);

        env.simApi.release(channel);
        long deadline = System.currentTimeMillis() + 10_000L;
        while (System.currentTimeMillis() < deadline
                && env.simApi.state(channel).get("orders").size() < 1) {
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        assertThat(env.simApi.state(channel).get("orders").size()).isEqualTo(1);
        env.simApi.complete(channel, ref, channelTerminalStatus, env.clock.instant());
        return new ManualTodo(walletId, topupId, channel, ref, amount);
    }

    private long prepareReconciliationBatch() {
        long walletId = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        LocalDate day = currentDay();
        Resp topup = env.api.topup(CLIENT, "ops-recon-" + UUID.randomUUID(), walletId, 4_000L, channel);
        assertThat(topup.status()).isEqualTo(201);
        String ref = topup.body().get("merchantReference").asText();
        env.simApi.complete(channel, ref, "SUCCEEDED", day.atTime(10, 0).toInstant(ZoneOffset.UTC));
        assertThat(env.simApi.callback(channel, ref, 1)).containsExactly("APPLIED_SUCCEEDED");

        // Amount mismatch generates an OPEN recon_case immediately on import
        Map<String, Object> adj = new LinkedHashMap<>();
        adj.put("merchantReference", ref);
        adj.put("amount", 4_001L);
        adj.put("drop", false);
        adj.put("copies", 1);
        env.simApi.generateSettlement(channel, day, Map.of("adjustments", List.of(adj)));

        Resp imported = env.api.http().send("POST", "/api/ops/reconciliation/batches",
                bearerHeaders(TOKEN_OP_A, null),
                Map.of("channel", channel, "settlementDay", day.toString()));
        assertThat(imported.status()).as("import batch: %s", imported.raw()).isEqualTo(201);
        return imported.body().get("batch").get("batchId").asLong();
    }

    private long firstCaseId(long batchId) {
        return ((Number) env.db.row(
                "SELECT c.id FROM recon_case c JOIN recon_judgment j ON j.id = c.judgment_id "
                        + "WHERE j.batch_id = ? ORDER BY c.id LIMIT 1",
                batchId).get("id")).longValue();
    }

    private LocalDate currentDay() {
        return env.clock.instant().atOffset(ZoneOffset.UTC).toLocalDate();
    }

    private String orderStatus(long topupId) {
        Resp r = env.api.getTopup(CLIENT, topupId);
        assertThat(r.status()).isEqualTo(200);
        return r.body().get("status").asText();
    }

    private static Map<String, String> bearerHeaders(String token, String optionalOperatorHeader) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("X-Client-Id", CLIENT);
        h.put("Authorization", "Bearer " + token);
        if (optionalOperatorHeader != null) {
            h.put("X-Operator-Id", optionalOperatorHeader);
        }
        return h;
    }

    private void assertAudit() {
        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        assertThat(audit.passed())
                .withFailMessage("GlobalLedgerAudit failed: %s",
                        audit.checks().stream().filter(c -> !c.passed()).toList())
                .isTrue();
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
