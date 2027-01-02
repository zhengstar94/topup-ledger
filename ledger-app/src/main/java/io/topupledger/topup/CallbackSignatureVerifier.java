package io.topupledger.topup;

import io.topupledger.common.ApiException;
import io.topupledger.common.LedgerProperties;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HexFormat;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Verifies inbound channel callback requests using HMAC-SHA256 over the exact raw UTF-8 HTTP body
 * and an independent UTC transport wall clock (never the mutable business clock).
 */
@Component
public class CallbackSignatureVerifier {

    public static final String HEADER_TIMESTAMP = "X-Channel-Timestamp";
    public static final String HEADER_SIGNATURE = "X-Channel-Signature";

    private static final Logger log = LoggerFactory.getLogger(CallbackSignatureVerifier.class);
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final String SIGNATURE_VERSION = "v1";
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile("^[0-9]+$");
    private static final Pattern SIGNATURE_PATTERN = Pattern.compile("^v1=[0-9a-f]{64}$");
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private final LedgerProperties.CallbackSignature config;
    private final Clock transportClock;

    @Autowired
    public CallbackSignatureVerifier(LedgerProperties properties) {
        this(properties.callbackSignature(), Clock.systemUTC());
    }

    CallbackSignatureVerifier(LedgerProperties.CallbackSignature config, Clock transportClock) {
        this.config = config;
        this.transportClock = transportClock;
    }

    public void verify(String method, String path, String timestampHeader, String signatureHeader, byte[] rawBody) {
        if (!config.enabled()) {
            return;
        }
        if (timestampHeader == null || timestampHeader.isEmpty()
                || signatureHeader == null || signatureHeader.isEmpty()) {
            log.warn("Rejected channel callback: missing signature or timestamp header (method={}, path={})",
                    method, path);
            throw ApiException.unauthorized("CALLBACK_SIGNATURE_MISSING",
                    "X-Channel-Timestamp and X-Channel-Signature headers are required");
        }
        if (!TIMESTAMP_PATTERN.matcher(timestampHeader).matches()) {
            log.warn("Rejected channel callback: malformed timestamp header (method={}, path={})", method, path);
            throw ApiException.unauthorized("CALLBACK_SIGNATURE_INVALID",
                    "Invalid callback timestamp or signature format");
        }
        final long timestampSeconds;
        try {
            timestampSeconds = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            log.warn("Rejected channel callback: timestamp overflow (method={}, path={})", method, path);
            throw ApiException.unauthorized("CALLBACK_SIGNATURE_INVALID",
                    "Invalid callback timestamp or signature format");
        }
        if (!SIGNATURE_PATTERN.matcher(signatureHeader).matches()) {
            log.warn("Rejected channel callback: malformed signature header (method={}, path={})", method, path);
            throw ApiException.unauthorized("CALLBACK_SIGNATURE_INVALID",
                    "Invalid callback timestamp or signature format");
        }

        long nowEpochSeconds = transportClock.instant().getEpochSecond();
        long skewSeconds = timestampSeconds >= nowEpochSeconds
                ? timestampSeconds - nowEpochSeconds
                : nowEpochSeconds - timestampSeconds;
        long maxSkewSeconds = config.maxSkew().toSeconds();
        if (skewSeconds > maxSkewSeconds) {
            log.warn("Rejected channel callback: timestamp outside window (method={}, path={}, skewSeconds={})",
                    method, path, skewSeconds);
            throw ApiException.unauthorized("CALLBACK_TIMESTAMP_OUT_OF_WINDOW",
                    "Callback timestamp is outside the allowed window");
        }

        String expectedSignature = computeSignature(method, path, timestampHeader,
                rawBody == null ? new byte[0] : rawBody, config.secret());
        if (!MessageDigest.isEqual(
                expectedSignature.getBytes(StandardCharsets.UTF_8),
                signatureHeader.getBytes(StandardCharsets.UTF_8))) {
            log.warn("Rejected channel callback: signature mismatch (method={}, path={})", method, path);
            throw ApiException.unauthorized("CALLBACK_SIGNATURE_INVALID", "Invalid callback signature");
        }
    }

    static String computeSignature(String method, String path, String timestampHeader, byte[] rawBody, String secret) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            byte[] prefix = (SIGNATURE_VERSION + "\n" + method + "\n" + path + "\n" + timestampHeader + "\n")
                    .getBytes(StandardCharsets.UTF_8);
            mac.update(prefix);
            mac.update(rawBody);
            return SIGNATURE_VERSION + "=" + LOWER_HEX.formatHex(mac.doFinal());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to compute callback HMAC-SHA256", e);
        }
    }
}
