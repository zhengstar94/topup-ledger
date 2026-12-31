package io.topupledger.drills.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** Minimal real-HTTP client used by drills to act as an API caller. */
public class Http {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    public record Resp(int status, JsonNode body, String raw, HttpResponse<String> response) {
        public String header(String name) {
            return response.headers().firstValue(name).orElse(null);
        }

        public String code() {
            return body != null && body.hasNonNull("code") ? body.get("code").asText() : null;
        }
    }

    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();
    private final String baseUrl;

    public Http(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public String baseUrl() {
        return baseUrl;
    }

    public Resp send(String method, String path, Map<String, String> headers, Object body) {
        try {
            return sendWithTimeout(method, path, headers, body, Duration.ofSeconds(60));
        } catch (IOException e) {
            throw new IllegalStateException(method + " " + path + " failed", e);
        }
    }

    /** Lets a drill observe a real client-side timeout (java.net.http.HttpTimeoutException). */
    public Resp sendWithTimeout(String method, String path, Map<String, String> headers, Object body,
                                Duration timeout) throws IOException {
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(timeout);
            if (headers != null) {
                headers.forEach(builder::header);
            }
            if (body == null) {
                builder.method(method, HttpRequest.BodyPublishers.noBody());
            } else if (body instanceof String text) {
                builder.header("Content-Type", "text/plain; charset=utf-8")
                        .method(method, HttpRequest.BodyPublishers.ofString(text));
            } else {
                builder.header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body)));
            }
            HttpResponse<String> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            JsonNode json = null;
            String raw = response.body();
            if (raw != null && !raw.isBlank()) {
                try {
                    json = MAPPER.readTree(raw);
                } catch (IOException notJson) {
                    json = null;
                }
            }
            return new Resp(response.statusCode(), json, raw, response);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
