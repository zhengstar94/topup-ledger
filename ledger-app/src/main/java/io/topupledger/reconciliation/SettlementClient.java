package io.topupledger.reconciliation;

import com.fasterxml.jackson.databind.JsonNode;
import io.topupledger.common.ApiException;
import io.topupledger.common.LedgerProperties;
import java.net.http.HttpClient;
import java.time.LocalDate;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

/** Downloads settlement files and the ready marker from the channel over HTTP. Never called inside a transaction. */
@Component
public class SettlementClient {

    private final RestClient http;

    public SettlementClient(LedgerProperties properties) {
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(properties.channel().connectTimeout()).build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(client);
        factory.setReadTimeout(properties.channel().readTimeout());
        this.http = RestClient.builder().baseUrl(properties.channel().baseUrl()).requestFactory(factory).build();
    }

    public String fetchFile(String channel, LocalDate day) {
        try {
            String body = http.get().uri("/channel/settlements/{channel}/{day}/file", channel, day).retrieve()
                    .body(String.class);
            if (body == null || body.isBlank()) {
                throw new ApiException(HttpStatus.BAD_GATEWAY, "SETTLEMENT_FILE_UNAVAILABLE", "Empty file");
            }
            return body;
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 404) {
                throw ApiException.notFound("SETTLEMENT_FILE_NOT_AVAILABLE",
                        "The channel has no settlement file for " + channel + " " + day);
            }
            throw new ApiException(HttpStatus.BAD_GATEWAY, "SETTLEMENT_FILE_UNAVAILABLE",
                    "Channel answered HTTP " + e.getStatusCode().value());
        } catch (ApiException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new ApiException(HttpStatus.BAD_GATEWAY, "SETTLEMENT_FILE_UNAVAILABLE", "Channel did not answer");
        }
    }

    /** True only on an explicit "ready" answer; any failure counts as "not known to be ready". */
    public boolean fetchReady(String channel, LocalDate day) {
        try {
            JsonNode node = http.get().uri("/channel/settlements/{channel}/{day}/ready", channel, day).retrieve()
                    .body(JsonNode.class);
            return node != null && node.path("ready").asBoolean(false);
        } catch (RuntimeException e) {
            return false;
        }
    }
}
