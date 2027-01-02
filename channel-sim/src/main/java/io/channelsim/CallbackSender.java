package io.channelsim;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Sends the channel's asynchronous result notification to the merchant over HTTP. */
@Component
public class CallbackSender {

    public static final String HEADER_TIMESTAMP = "X-Channel-Timestamp";
    public static final String HEADER_SIGNATURE = "X-Channel-Signature";

    private static final Logger log = LoggerFactory.getLogger(CallbackSender.class);
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final String SIGNATURE_VERSION = "v1";
    private static final HexFormat LOWER_HEX = HexFormat.of();

    public record Delivery(int httpStatus, String body) {}

    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).build();
    private final ObjectMapper mapper;
    private final SimProperties.CallbackSignature signatureConfig;
    private final Clock transportClock;

    @Autowired
    public CallbackSender(ObjectMapper mapper, SimProperties properties) {
        this(mapper, properties.callbackSignature(), Clock.systemUTC());
    }

    CallbackSender(ObjectMapper mapper, SimProperties.CallbackSignature signatureConfig, Clock transportClock) {
        this.mapper = mapper;
        this.signatureConfig = signatureConfig;
        this.transportClock = transportClock;
    }

    public Delivery send(String callbackUrl, String channel, String merchantReference, String status, long amount,
                         String channelTxnId, String completedAt) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("merchantReference", merchantReference);
        body.put("status", status);
        body.put("amount", amount);
        body.put("channelTxnId", channelTxnId);
        body.put("completedAt", completedAt);
        try {
            URI uri = URI.create(callbackUrl);
            byte[] rawBody = mapper.writeValueAsBytes(body);
            HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json");
            if (signatureConfig.enabled()) {
                String timestamp = String.valueOf(transportClock.instant().getEpochSecond());
                String path = uri.getRawPath();
                String signature = sign("POST", path, timestamp, rawBody, signatureConfig.secret());
                requestBuilder.header(HEADER_TIMESTAMP, timestamp);
                requestBuilder.header(HEADER_SIGNATURE, signature);
            }
            HttpRequest request = requestBuilder
                    .POST(HttpRequest.BodyPublishers.ofByteArray(rawBody))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new Delivery(response.statusCode(), response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Delivery(0, "INTERRUPTED");
        } catch (Exception e) {
            log.warn("Callback to {} for ref={} failed: {}", callbackUrl, merchantReference, e.toString());
            return new Delivery(0, "DELIVERY_FAILED: " + e);
        }
    }

    private static String sign(String method, String path, String timestamp, byte[] rawBody, String secret) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            byte[] prefix = (SIGNATURE_VERSION + "\n" + method + "\n" + path + "\n" + timestamp + "\n")
                    .getBytes(StandardCharsets.UTF_8);
            mac.update(prefix);
            mac.update(rawBody);
            return SIGNATURE_VERSION + "=" + LOWER_HEX.formatHex(mac.doFinal());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to sign callback payload", e);
        }
    }
}
