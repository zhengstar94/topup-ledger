package io.topupledger.topup;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.topupledger.common.ApiException;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Inbound HTTP callback from the channel. */
@RestController
@RequestMapping("/api/channel-callbacks")
public class ChannelCallbackController {

    public record TopupCallback(String channel, String merchantReference, String status, Long amount,
                                String channelTxnId, Instant completedAt) {}

    private final ChannelConfirmationService confirmations;
    private final CallbackSignatureVerifier signatureVerifier;
    private final ObjectMapper mapper;

    public ChannelCallbackController(ChannelConfirmationService confirmations,
                                     CallbackSignatureVerifier signatureVerifier,
                                     ObjectMapper mapper) {
        this.confirmations = confirmations;
        this.signatureVerifier = signatureVerifier;
        this.mapper = mapper;
    }

    @PostMapping("/topups")
    public Map<String, String> topup(HttpServletRequest request,
                                     @RequestBody(required = false) byte[] rawBody) {
        byte[] bodyBytes = rawBody == null ? new byte[0] : rawBody;
        signatureVerifier.verify(
                request.getMethod(),
                request.getRequestURI(),
                request.getHeader(CallbackSignatureVerifier.HEADER_TIMESTAMP),
                request.getHeader(CallbackSignatureVerifier.HEADER_SIGNATURE),
                bodyBytes);

        if (bodyBytes.length == 0) {
            throw ApiException.badRequest("INVALID_REQUEST", "Malformed request");
        }
        final TopupCallback callback;
        try {
            callback = mapper.readValue(bodyBytes, TopupCallback.class);
        } catch (IOException e) {
            throw ApiException.badRequest("INVALID_REQUEST", "Malformed request");
        }
        if (callback == null || callback.channel() == null || callback.merchantReference() == null
                || callback.amount() == null || callback.completedAt() == null) {
            throw ApiException.badRequest("INVALID_CALLBACK",
                    "channel, merchantReference, status, amount and completedAt are required");
        }
        TopupStatus status;
        if ("SUCCEEDED".equals(callback.status())) {
            status = TopupStatus.SUCCEEDED;
        } else if ("FAILED".equals(callback.status())) {
            status = TopupStatus.FAILED;
        } else {
            throw ApiException.badRequest("INVALID_CALLBACK", "status must be SUCCEEDED or FAILED");
        }
        ChannelConfirmationService.Result result = confirmations.apply(new ChannelConfirmation(callback.channel(),
                callback.merchantReference(), status, callback.amount(), callback.channelTxnId(),
                callback.completedAt(), "CALLBACK"));
        if (result == ChannelConfirmationService.Result.ORDER_NOT_FOUND) {
            throw ApiException.notFound("TOPUP_NOT_FOUND", "No top-up for this channel and merchantReference");
        }
        return Map.of("result", result.name());
    }
}
