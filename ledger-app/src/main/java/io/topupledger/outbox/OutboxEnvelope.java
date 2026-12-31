package io.topupledger.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.UUID;

/** The Kafka record value: a self-contained event, so a consumer never needs arrival order. */
public final class OutboxEnvelope {

    public static final String HEADER_EVENT_ID = "event_id";
    public static final String HEADER_EVENT_TYPE = "event_type";
    public static final String HEADER_BUSINESS_ID = "business_id";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private OutboxEnvelope() {}

    public static String build(UUID eventId, long eventSeq, String eventType, String businessId, long walletId,
                               Instant occurredAt, String payloadJson) {
        try {
            ObjectNode node = MAPPER.createObjectNode();
            node.put("eventId", eventId.toString());
            node.put("eventSeq", eventSeq);
            node.put("eventType", eventType);
            node.put("businessId", businessId);
            node.put("walletId", walletId);
            node.put("occurredAt", occurredAt.toString());
            node.set("payload", MAPPER.readTree(payloadJson));
            return MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
