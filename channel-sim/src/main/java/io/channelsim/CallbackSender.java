package io.channelsim;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Sends the channel's asynchronous result notification to the merchant over HTTP. */
@Component
public class CallbackSender {

    private static final Logger log = LoggerFactory.getLogger(CallbackSender.class);

    public record Delivery(int httpStatus, String body) {}

    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).build();
    private final ObjectMapper mapper;

    public CallbackSender(ObjectMapper mapper) {
        this.mapper = mapper;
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
            HttpRequest request = HttpRequest.newBuilder(URI.create(callbackUrl))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)))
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
}
