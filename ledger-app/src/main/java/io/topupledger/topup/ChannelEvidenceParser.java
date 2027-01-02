package io.topupledger.topup;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * Strict channel inquiry JSON parsing for manual resolution. Does not coerce strings/decimals into
 * amounts. Background inquiry continues to use {@link ChannelClient#inquire(String, String)}.
 */
public final class ChannelEvidenceParser {

    private ChannelEvidenceParser() {}

    public record Parsed(
            ChannelClient.InquiryState state,
            Long amount,
            String channelTxnId,
            Instant completedAt,
            String channel,
            String merchantReference,
            String currency,
            String detail) {}

    public static Parsed parse(JsonNode node) {
        if (node == null || !node.hasNonNull("state")) {
            return inconclusive("MISSING_STATE");
        }
        String stateText = text(node, "state");
        ChannelClient.InquiryState state;
        try {
            state = ChannelClient.InquiryState.valueOf(stateText);
        } catch (RuntimeException e) {
            return inconclusive("UNKNOWN_STATE:" + stateText);
        }

        String channel = textOrNull(node, "channel");
        String merchantReference = textOrNull(node, "merchantReference");
        String currency = textOrNull(node, "currency");
        String channelTxnId = textOrNull(node, "channelTxnId");
        Instant completedAt = null;
        if (node.has("completedAt") && !node.get("completedAt").isNull()) {
            if (!node.get("completedAt").isTextual()) {
                return inconclusive("COMPLETED_AT_NOT_TEXT");
            }
            try {
                completedAt = Instant.parse(node.get("completedAt").asText());
            } catch (DateTimeParseException e) {
                return inconclusive("COMPLETED_AT_INVALID");
            }
        }

        Long amount = null;
        if (node.has("amount") && !node.get("amount").isNull()) {
            JsonNode amountNode = node.get("amount");
            // Reject strings, decimals, and non-integral numeric JSON values (no coercion).
            if (!amountNode.isNumber() || !amountNode.canConvertToLong() || amountNode.isFloatingPointNumber()) {
                return inconclusive("AMOUNT_NOT_INTEGRAL");
            }
            // canConvertToLong still allows 1.0 in some Jackson versions; require integral number token.
            if (!amountNode.isIntegralNumber()) {
                return inconclusive("AMOUNT_NOT_INTEGRAL");
            }
            long value = amountNode.longValue();
            if (value <= 0) {
                return inconclusive("AMOUNT_NOT_POSITIVE");
            }
            amount = value;
        }

        return new Parsed(state, amount, channelTxnId, completedAt, channel, merchantReference, currency,
                state.name());
    }

    private static Parsed inconclusive(String detail) {
        return new Parsed(ChannelClient.InquiryState.UNKNOWN, null, null, null, null, null, null, detail);
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? "" : v.asText();
    }

    private static String textOrNull(JsonNode node, String field) {
        if (!node.has(field) || node.get(field).isNull()) {
            return null;
        }
        if (!node.get(field).isTextual() && !node.get(field).isNumber()) {
            // channel/merchantReference/currency/txnId must be textual for strict evidence
            if (!node.get(field).isTextual()) {
                return null;
            }
        }
        if (!node.get(field).isTextual()) {
            return null;
        }
        String value = node.get(field).asText();
        return value.isBlank() ? null : value;
    }
}
