package io.topupledger.drills.special;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import io.channelsim.ChannelSimApplication;
import io.topupledger.LedgerApplication;
import io.topupledger.drills.support.DrillConfig;
import io.topupledger.drills.support.DrillEnv;
import io.topupledger.drills.support.GlobalLedgerAudit;
import io.topupledger.drills.support.Http;
import io.topupledger.drills.support.Http.Resp;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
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
 * Security Stage 1 regressions: external channel callback HMAC-SHA256 verification and time-window
 * enforcement on real PostgreSQL + channel-sim.
 */
@Tag("callback-signature-regression")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class CallbackSignatureRegressionTests {

    private static final String CLIENT = "cb-sig-client";
    private static final String CALLBACK_PATH = "/api/channel-callbacks/topups";
    private static final String HEADER_TIMESTAMP = "X-Channel-Timestamp";
    private static final String HEADER_SIGNATURE = "X-Channel-Signature";
    private static final String DEMO_SECRET = envOrDefault(
            "LEDGER_CALLBACK_HMAC_SECRET", "local-demo-callback-hmac-secret-do-not-use-in-prod");
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private static final HttpClient RAW_HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private static DrillEnv env;

    @BeforeAll
    static void start() {
        env = DrillEnv.start();
        System.out.println("CALLBACK_SIGNATURE_REGRESSION_DB=" + env.db.database());
    }

    @AfterAll
    static void stop() {
        if (env != null) {
            env.close();
        }
    }

    @Test
    @Order(1)
    void validSignedCallbackCreditsOnce() throws Exception {
        PendingTopup order = createPendingTopup(5_000L);
        long nowSec = Instant.now().getEpochSecond();

        // Conflicting channelTxnId on a PENDING order with an existing channel_txn_id must record conflict and not post.
        String conflictingJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, "CH-CONFLICT-" + order.topupId, env.clock.instant());
        RawResp conflictResp = sendRawCallback(conflictingJson, Map.of(
                HEADER_TIMESTAMP, String.valueOf(nowSec),
                HEADER_SIGNATURE, sign("POST", CALLBACK_PATH, String.valueOf(nowSec), conflictingJson, DEMO_SECRET)));
        assertThat(conflictResp.status).isEqualTo(200);
        assertThat(conflictResp.body.get("result").asText()).isEqualTo("CONFLICT_RECORDED");
        assertThat(orderStatus(order.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(0L);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(0L);
        assertThat(env.db.row("SELECT channel_txn_id FROM topup_order WHERE id = ?", order.topupId)
                .get("channel_txn_id")).isEqualTo(order.channelTxnId);
        assertThat(env.db.count(
                "SELECT COUNT(*) FROM exception_record WHERE business_id = ? "
                        + "AND type = 'CHANNEL_CONFLICT' AND detail LIKE '%FIRST_CONFIRMATION_TXN_ID_CONFLICT%'",
                order.merchantReference)).isEqualTo(1L);

        String rawJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, order.channelTxnId, env.clock.instant());
        String sig = sign("POST", CALLBACK_PATH, String.valueOf(nowSec), rawJson, DEMO_SECRET);

        RawResp resp = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, String.valueOf(nowSec),
                HEADER_SIGNATURE, sig));

        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body.get("result").asText()).isEqualTo("APPLIED_SUCCEEDED");
        assertThat(orderStatus(order.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(order.amount);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(1L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS valid_signed topupId=" + order.topupId + " status=" + resp.status);
    }

    @Test
    @Order(2)
    void missingSignatureOrTimestampHeadersRejectedFailClosed() throws Exception {
        PendingTopup order = createPendingTopup(4_200L);
        String rawJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, "CH-MISSING-1", env.clock.instant());
        long nowSec = Instant.now().getEpochSecond();
        String sig = sign("POST", CALLBACK_PATH, String.valueOf(nowSec), rawJson, DEMO_SECRET);

        // 1) Missing both headers
        RawResp missingBoth = sendRawCallback(rawJson, Map.of());
        assertThat(missingBoth.status).isEqualTo(401);
        assertThat(missingBoth.code()).isEqualTo("CALLBACK_SIGNATURE_MISSING");

        // 2) Missing X-Channel-Signature
        RawResp missingSig = sendRawCallback(rawJson, Map.of(HEADER_TIMESTAMP, String.valueOf(nowSec)));
        assertThat(missingSig.status).isEqualTo(401);
        assertThat(missingSig.code()).isEqualTo("CALLBACK_SIGNATURE_MISSING");

        // 3) Missing X-Channel-Timestamp
        RawResp missingTs = sendRawCallback(rawJson, Map.of(HEADER_SIGNATURE, sig));
        assertThat(missingTs.status).isEqualTo(401);
        assertThat(missingTs.code()).isEqualTo("CALLBACK_SIGNATURE_MISSING");

        assertThat(orderStatus(order.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(0L);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(0L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS missing_headers topupId=" + order.topupId
                + " statuses=" + missingBoth.status + "," + missingSig.status + "," + missingTs.status);
    }

    @Test
    @Order(3)
    void tamperedBodyAfterSigningRejected() throws Exception {
        PendingTopup order = createPendingTopup(3_000L);
        String signedJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, "CH-TAMPER-1", env.clock.instant());
        long nowSec = Instant.now().getEpochSecond();
        String sig = sign("POST", CALLBACK_PATH, String.valueOf(nowSec), signedJson, DEMO_SECRET);

        // 1) Tamper amount in JSON body
        String tamperedAmount = signedJson.replace("\"amount\":3000", "\"amount\":9999");
        RawResp respAmount = sendRawCallback(tamperedAmount, Map.of(
                HEADER_TIMESTAMP, String.valueOf(nowSec),
                HEADER_SIGNATURE, sig));
        assertThat(respAmount.status).isEqualTo(401);
        assertThat(respAmount.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");

        // 2) Tamper a single raw byte (trailing space) — proves raw UTF-8 bytes are verified, not re-serialized JSON
        String tamperedByte = signedJson + " ";
        RawResp respByte = sendRawCallback(tamperedByte, Map.of(
                HEADER_TIMESTAMP, String.valueOf(nowSec),
                HEADER_SIGNATURE, sig));
        assertThat(respByte.status).isEqualTo(401);
        assertThat(respByte.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");

        assertThat(orderStatus(order.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(0L);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(0L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS tampered_body topupId=" + order.topupId
                + " statuses=" + respAmount.status + "," + respByte.status);
    }

    @Test
    @Order(4)
    void wrongSecretMethodPathOrMalformedHeadersRejected() throws Exception {
        PendingTopup order = createPendingTopup(2_500L);
        String rawJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, "CH-INVALID-1", env.clock.instant());
        long nowSec = Instant.now().getEpochSecond();
        String ts = String.valueOf(nowSec);
        String validSig = sign("POST", CALLBACK_PATH, ts, rawJson, DEMO_SECRET);

        // Wrong secret
        RawResp wrongSecret = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, ts,
                HEADER_SIGNATURE, sign("POST", CALLBACK_PATH, ts, rawJson, "wrong-secret-at-least-16-bytes")));
        assertThat(wrongSecret.status).isEqualTo(401);
        assertThat(wrongSecret.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");

        // Wrong HTTP method in canonical payload
        RawResp wrongMethod = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, ts,
                HEADER_SIGNATURE, sign("PUT", CALLBACK_PATH, ts, rawJson, DEMO_SECRET)));
        assertThat(wrongMethod.status).isEqualTo(401);
        assertThat(wrongMethod.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");

        // Wrong path in canonical payload
        RawResp wrongPath = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, ts,
                HEADER_SIGNATURE, sign("POST", "/api/channel-callbacks/other", ts, rawJson, DEMO_SECRET)));
        assertThat(wrongPath.status).isEqualTo(401);
        assertThat(wrongPath.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");

        // Malformed signature formats: missing v1= prefix, uppercase hex, wrong version, truncated hex, internal space
        for (String badSig : List.of(
                validSig.substring(3),
                "v1=" + validSig.substring(3).toUpperCase(),
                "v2=" + validSig.substring(3),
                "v1=abcd",
                "v1= " + validSig.substring(3))) {
            RawResp resp = sendRawCallback(rawJson, Map.of(
                    HEADER_TIMESTAMP, ts,
                    HEADER_SIGNATURE, badSig));
            assertThat(resp.status).isEqualTo(401);
            assertThat(resp.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");
        }

        // Malformed timestamp formats: internal whitespace, non-numeric, negative, float
        for (String badTs : List.of(ts.substring(0, 5) + " " + ts.substring(5), "not-a-number", "-100", ts + ".0")) {
            RawResp resp = sendRawCallback(rawJson, Map.of(
                    HEADER_TIMESTAMP, badTs,
                    HEADER_SIGNATURE, validSig));
            assertThat(resp.status).isEqualTo(401);
            assertThat(resp.code()).isEqualTo("CALLBACK_SIGNATURE_INVALID");
        }

        assertThat(orderStatus(order.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(0L);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(0L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS invalid_secret_method_path_format topupId=" + order.topupId);
    }

    @Test
    @Order(5)
    void expiredAndFutureTimestampsOutsideWindowRejected() throws Exception {
        PendingTopup order = createPendingTopup(6_100L);
        String rawJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, "CH-WINDOW-1", env.clock.instant());
        long nowSec = Instant.now().getEpochSecond();

        // Expired: now - 600s (> 300s default maxSkew)
        String expiredTs = String.valueOf(nowSec - 600L);
        RawResp expiredResp = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, expiredTs,
                HEADER_SIGNATURE, sign("POST", CALLBACK_PATH, expiredTs, rawJson, DEMO_SECRET)));
        assertThat(expiredResp.status).isEqualTo(401);
        assertThat(expiredResp.code()).isEqualTo("CALLBACK_TIMESTAMP_OUT_OF_WINDOW");

        // Future out-of-window: now + 600s (> 300s default maxSkew)
        String futureTs = String.valueOf(nowSec + 600L);
        RawResp futureResp = sendRawCallback(rawJson, Map.of(
                HEADER_TIMESTAMP, futureTs,
                HEADER_SIGNATURE, sign("POST", CALLBACK_PATH, futureTs, rawJson, DEMO_SECRET)));
        assertThat(futureResp.status).isEqualTo(401);
        assertThat(futureResp.code()).isEqualTo("CALLBACK_TIMESTAMP_OUT_OF_WINDOW");

        assertThat(orderStatus(order.topupId)).isEqualTo("PENDING");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(0L);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(0L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS out_of_window topupId=" + order.topupId
                + " statuses=" + expiredResp.status + "," + futureResp.status);
    }

    @Test
    @Order(6)
    void validDuplicateCallbackWithinWindowIsIdempotentAndPassesAudit() throws Exception {
        PendingTopup order = createPendingTopup(7_700L);
        String rawJson = callbackJson(order.channel, order.merchantReference, "SUCCEEDED",
                order.amount, order.channelTxnId, env.clock.instant());
        long nowSec = Instant.now().getEpochSecond();
        Map<String, String> headers = Map.of(
                HEADER_TIMESTAMP, String.valueOf(nowSec),
                HEADER_SIGNATURE, sign("POST", CALLBACK_PATH, String.valueOf(nowSec), rawJson, DEMO_SECRET));

        RawResp first = sendRawCallback(rawJson, headers);
        assertThat(first.status).isEqualTo(200);
        assertThat(first.body.get("result").asText()).isEqualTo("APPLIED_SUCCEEDED");

        RawResp duplicate = sendRawCallback(rawJson, headers);
        assertThat(duplicate.status).isEqualTo(200);
        assertThat(duplicate.body.get("result").asText()).isEqualTo("DUPLICATE_NOOP");

        assertThat(orderStatus(order.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(order.amount);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(1L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS duplicate_within_window topupId=" + order.topupId
                + " results=" + first.body.get("result").asText() + "," + duplicate.body.get("result").asText());
    }

    @Test
    @Order(7)
    void businessClockAdvanceDoesNotBreakChannelSimCallback() {
        // Advance the injected business clock far past the 300s callback window (+6 hours)
        env.clock.advance(Duration.ofHours(6));

        PendingTopup order = createPendingTopup(8_800L);
        env.simApi.complete(order.channel, order.merchantReference, "SUCCEEDED", env.clock.instant());
        List<String> results = env.simApi.callback(order.channel, order.merchantReference, 1);

        assertThat(results).containsExactly("APPLIED_SUCCEEDED");
        assertThat(orderStatus(order.topupId)).isEqualTo("SUCCEEDED");
        assertThat(env.api.balance(CLIENT, order.walletId)).isEqualTo(order.amount);
        assertThat(ledgerTxCount(order.merchantReference)).isEqualTo(1L);
        assertAudit();
        System.out.println("CALLBACK_SIG_OBS clock_decoupled topupId=" + order.topupId + " results=" + results);
    }

    @Test
    @Order(8)
    void startupRejectsInvalidSignatureConfiguration() {
        // 1) Empty secret on ledger-app
        assertThatThrownBy(() -> startLedgerAppWith(Map.of(
                "ledger.callback-signature.enabled", "true",
                "ledger.callback-signature.secret", "",
                "ledger.callback-signature.max-skew", "300s")))
                .isInstanceOf(Exception.class);

        // 2) Short secret (< 16 UTF-8 bytes) on ledger-app
        assertThatThrownBy(() -> startLedgerAppWith(Map.of(
                "ledger.callback-signature.enabled", "true",
                "ledger.callback-signature.secret", "short-15-bytes!",
                "ledger.callback-signature.max-skew", "300s")))
                .isInstanceOf(Exception.class);

        // 3) Zero max-skew on ledger-app
        assertThatThrownBy(() -> startLedgerAppWith(Map.of(
                "ledger.callback-signature.enabled", "true",
                "ledger.callback-signature.secret", DEMO_SECRET,
                "ledger.callback-signature.max-skew", "0s")))
                .isInstanceOf(Exception.class);

        // 4) Negative max-skew on ledger-app
        assertThatThrownBy(() -> startLedgerAppWith(Map.of(
                "ledger.callback-signature.enabled", "true",
                "ledger.callback-signature.secret", DEMO_SECRET,
                "ledger.callback-signature.max-skew", "-10s")))
                .isInstanceOf(Exception.class);

        // 5) Short secret (< 16 UTF-8 bytes) on channel-sim
        assertThatThrownBy(() -> startChannelSimWith(Map.of(
                "sim.callback-signature.enabled", "true",
                "sim.callback-signature.secret", "short-15-bytes!")))
                .isInstanceOf(Exception.class);

        System.out.println("CALLBACK_SIG_OBS startup_validation_rejected_all_5_invalid_configs");
    }

    private void startLedgerAppWith(Map<String, String> overrides) {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("server.port", "0");
        props.put("spring.datasource.url", DrillConfig.jdbcUrl(env.db.database()));
        props.put("spring.datasource.username", DrillConfig.APP_USER);
        props.put("spring.datasource.password", DrillConfig.APP_PASSWORD);
        props.put("ledger.recon-datasource.username", DrillConfig.RECON_USER);
        props.put("ledger.recon-datasource.password", DrillConfig.RECON_PASSWORD);
        props.put("spring.flyway.user", DrillConfig.MIGRATOR_USER);
        props.put("spring.flyway.password", DrillConfig.MIGRATOR_PASSWORD);
        props.put("ledger.kafka.enabled", "false");
        props.putAll(overrides);
        String[] args = props.entrySet().stream()
                .map(e -> "--" + e.getKey() + "=" + e.getValue())
                .toArray(String[]::new);
        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(LedgerApplication.class)
                .profiles("drill")
                .run(args)) {
            assertThat(ctx.isActive()).isTrue();
        }
    }

    private void startChannelSimWith(Map<String, String> overrides) {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("spring.config.name", ChannelSimApplication.CONFIG_NAME);
        props.put("server.port", "0");
        props.putAll(overrides);
        String[] args = props.entrySet().stream()
                .map(e -> "--" + e.getKey() + "=" + e.getValue())
                .toArray(String[]::new);
        try (ConfigurableApplicationContext ctx = ChannelSimApplication.builder()
                .profiles("drill")
                .run(args)) {
            assertThat(ctx.isActive()).isTrue();
        }
    }

    private record PendingTopup(long walletId, long topupId, String channel, String merchantReference,
                                long amount, String channelTxnId) {}

    private PendingTopup createPendingTopup(long amount) {
        long walletId = env.api.createWallet(CLIENT);
        String channel = env.newChannel();
        Resp resp = env.api.topup(CLIENT, "cb-sig-" + UUID.randomUUID(), walletId, amount, channel);
        assertThat(resp.status()).isEqualTo(201);
        long topupId = resp.body().get("topupId").asLong();
        String ref = resp.body().get("merchantReference").asText();
        assertThat(orderStatus(topupId)).isEqualTo("PENDING");
        String channelTxnId = (String) env.db.row(
                "SELECT channel_txn_id FROM topup_order WHERE id = ?", topupId).get("channel_txn_id");
        assertThat(channelTxnId).isNotBlank();
        return new PendingTopup(walletId, topupId, channel, ref, amount, channelTxnId);
    }

    private String orderStatus(long topupId) {
        Resp r = env.api.getTopup(CLIENT, topupId);
        assertThat(r.status()).isEqualTo(200);
        return r.body().get("status").asText();
    }

    private long ledgerTxCount(String merchantReference) {
        return env.db.count("SELECT COUNT(*) FROM ledger_transaction WHERE business_id = ?", merchantReference);
    }

    private void assertAudit() {
        GlobalLedgerAudit.Result audit = GlobalLedgerAudit.run(env.db);
        assertThat(audit.passed())
                .withFailMessage("GlobalLedgerAudit failed: %s",
                        audit.checks().stream().filter(c -> !c.passed()).toList())
                .isTrue();
    }

    private static String callbackJson(String channel, String merchantReference, String status,
                                       long amount, String channelTxnId, Instant completedAt) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("merchantReference", merchantReference);
        body.put("status", status);
        body.put("amount", amount);
        body.put("channelTxnId", channelTxnId);
        body.put("completedAt", completedAt.toString());
        return Http.MAPPER.writeValueAsString(body);
    }

    private static String sign(String method, String path, String timestamp, String rawBody, String secret)
            throws Exception {
        byte[] prefix = ("v1\n" + method + "\n" + path + "\n" + timestamp + "\n").getBytes(StandardCharsets.UTF_8);
        byte[] bodyBytes = rawBody.getBytes(StandardCharsets.UTF_8);
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        mac.update(prefix);
        mac.update(bodyBytes);
        return "v1=" + LOWER_HEX.formatHex(mac.doFinal());
    }

    private record RawResp(int status, JsonNode body, String raw) {
        String code() {
            return body != null && body.hasNonNull("code") ? body.get("code").asText() : null;
        }
    }

    private RawResp sendRawCallback(String rawJson, Map<String, String> headers) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + env.appPort() + CALLBACK_PATH))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json");
        headers.forEach(builder::header);
        builder.POST(HttpRequest.BodyPublishers.ofByteArray(rawJson.getBytes(StandardCharsets.UTF_8)));
        HttpResponse<String> response = RAW_HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        JsonNode json = null;
        if (response.body() != null && !response.body().isBlank()) {
            try {
                json = Http.MAPPER.readTree(response.body());
            } catch (Exception ignored) {
                json = null;
            }
        }
        return new RawResp(response.statusCode(), json, response.body());
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
