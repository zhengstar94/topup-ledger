package io.topupledger.common;

public final class ClientIds {

    public static final String HEADER = "X-Client-Id";
    public static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    private ClientIds() {}

    /** X-Client-Id only separates demo callers from each other. It is not authentication. */
    public static String require(String clientId) {
        if (clientId == null || clientId.isBlank() || clientId.length() > 64) {
            throw ApiException.badRequest("INVALID_CLIENT_ID", "X-Client-Id must be 1..64 characters");
        }
        return clientId.trim();
    }

    public static String requireKey(String key) {
        if (key == null || key.isBlank() || key.length() > 128) {
            throw ApiException.badRequest("INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1..128 characters");
        }
        return key.trim();
    }
}
