package io.topupledger.topup;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.topupledger.common.LedgerProperties;
import java.net.http.HttpClient;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

/** HTTP client for the channel. Never called while a database transaction is open. */
@Component
public class ChannelClient {

    private static final Logger log = LoggerFactory.getLogger(ChannelClient.class);

    public enum SubmitOutcome { ACCEPTED, REJECTED, NO_ANSWER }

    public record SubmitResult(SubmitOutcome outcome, String channelTxnId, String detail) {}

    public enum InquiryState { ACCEPTED, PROCESSING, SUCCEEDED, FAILED, NOT_FOUND, UNKNOWN }

    public record InquiryResult(InquiryState state, Long amount, String channelTxnId, Instant completedAt,
                                String detail) {}

    private final RestClient http;
    private final ObjectMapper mapper;
    private final String callbackUrl;

    public ChannelClient(LedgerProperties properties, ObjectMapper mapper) {
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(properties.channel().connectTimeout())
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(client);
        factory.setReadTimeout(properties.channel().readTimeout());
        this.http = RestClient.builder().baseUrl(properties.channel().baseUrl()).requestFactory(factory).build();
        this.mapper = mapper;
        this.callbackUrl = properties.callbackUrl();
    }

    /** Places (or re-sends, with the same merchant_reference) an order at the channel. */
    public SubmitResult submit(TopupOrder order) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", order.channel());
        body.put("merchantReference", order.merchantReference());
        body.put("amount", order.amount());
        body.put("currency", order.currency());
        body.put("callbackUrl", callbackUrl);
        try {
            JsonNode node = http.post().uri("/channel/orders").contentType(MediaType.APPLICATION_JSON).body(body)
                    .retrieve().body(JsonNode.class);
            String txnId = node != null && node.hasNonNull("channelTxnId") ? node.get("channelTxnId").asText() : null;
            return new SubmitResult(SubmitOutcome.ACCEPTED, txnId, "ACCEPTED");
        } catch (RestClientResponseException e) {
            String code = errorCode(e);
            if (e.getStatusCode().is4xxClientError()) {
                return new SubmitResult(SubmitOutcome.REJECTED, null, "REJECTED:" + code);
            }
            return new SubmitResult(SubmitOutcome.NO_ANSWER, null, "HTTP_" + e.getStatusCode().value());
        } catch (RuntimeException e) {
            // Timeout or connection failure: we do not know whether the channel got the order.
            log.warn("Channel submit got no answer for ref={}: {}", order.merchantReference(), e.toString());
            return new SubmitResult(SubmitOutcome.NO_ANSWER, null, "NO_ANSWER");
        }
    }

    public InquiryResult inquire(String channel, String merchantReference) {
        try {
            JsonNode node = http.get().uri("/channel/orders/{channel}/{ref}", channel, merchantReference)
                    .retrieve().body(JsonNode.class);
            if (node == null || !node.hasNonNull("state")) {
                return new InquiryResult(InquiryState.UNKNOWN, null, null, null, "EMPTY_BODY");
            }
            InquiryState state;
            try {
                state = InquiryState.valueOf(node.get("state").asText());
            } catch (IllegalArgumentException e) {
                return new InquiryResult(InquiryState.UNKNOWN, null, null, null, "UNRECOGNISED_STATE");
            }
            if (state == InquiryState.NOT_FOUND || state == InquiryState.UNKNOWN) {
                return new InquiryResult(InquiryState.UNKNOWN, null, null, null, "UNRECOGNISED_STATE");
            }
            Long amount = node.hasNonNull("amount") ? node.get("amount").asLong() : null;
            String txnId = node.hasNonNull("channelTxnId") ? node.get("channelTxnId").asText() : null;
            Instant completedAt = node.hasNonNull("completedAt") ? Instant.parse(node.get("completedAt").asText()) : null;
            if ((state == InquiryState.SUCCEEDED || state == InquiryState.FAILED)
                    && (amount == null || completedAt == null)) {
                return new InquiryResult(InquiryState.UNKNOWN, null, null, null, "INCOMPLETE_TERMINAL_ANSWER");
            }
            return new InquiryResult(state, amount, txnId, completedAt, state.name());
        } catch (RestClientResponseException e) {
            // Only an explicit "no such order" answer counts as NOT_FOUND; a bare 404 does not.
            if (e.getStatusCode().value() == 404 && "ORDER_NOT_FOUND".equals(errorCode(e))) {
                return new InquiryResult(InquiryState.NOT_FOUND, null, null, null, "NOT_FOUND");
            }
            return new InquiryResult(InquiryState.UNKNOWN, null, null, null,
                    "INQUIRY_FAILED:HTTP_" + e.getStatusCode().value());
        } catch (RuntimeException e) {
            log.warn("Channel inquiry failed for ref={}: {}", merchantReference, e.toString());
            return new InquiryResult(InquiryState.UNKNOWN, null, null, null, "INQUIRY_FAILED:NO_ANSWER");
        }
    }


    /**
     * Strict inquiry for manual resolution. Reuses the same HTTP GET as {@link #inquire} but parses
     * without amount coercion and exposes identity fields for snapshot binding.
     */
    public ChannelEvidenceParser.Parsed inquireStrict(String channel, String merchantReference) {
        try {
            JsonNode node = http.get().uri("/channel/orders/{channel}/{ref}", channel, merchantReference)
                    .retrieve().body(JsonNode.class);
            return ChannelEvidenceParser.parse(node);
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 404 && "ORDER_NOT_FOUND".equals(errorCode(e))) {
                return new ChannelEvidenceParser.Parsed(InquiryState.NOT_FOUND, null, null, null, null, null, null,
                        "NOT_FOUND");
            }
            return new ChannelEvidenceParser.Parsed(InquiryState.UNKNOWN, null, null, null, null, null, null,
                    "HTTP_" + e.getStatusCode().value());
        } catch (RuntimeException e) {
            log.warn("Strict channel inquire got no answer for {}/{}: {}", channel, merchantReference, e.toString());
            return new ChannelEvidenceParser.Parsed(InquiryState.UNKNOWN, null, null, null, null, null, null,
                    "NO_ANSWER");
        }
    }

    private String errorCode(RestClientResponseException e) {
        try {
            JsonNode node = mapper.readTree(e.getResponseBodyAsString());
            return node.hasNonNull("code") ? node.get("code").asText() : "UNSPECIFIED";
        } catch (Exception parse) {
            return "UNSPECIFIED";
        }
    }
}
