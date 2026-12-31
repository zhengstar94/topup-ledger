package io.topupledger.topup;

import io.topupledger.common.ClientIds;
import io.topupledger.idempotency.IdempotentResponses;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/topups")
public class TopupController {

    public record CreateTopupRequest(Long walletId, Long amount, String channel) {}

    private final TopupService topups;

    public TopupController(TopupService topups) {
        this.topups = topups;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestHeader(ClientIds.HEADER) String clientId,
                                         @RequestHeader(ClientIds.IDEMPOTENCY_HEADER) String idempotencyKey,
                                         @RequestBody CreateTopupRequest request) {
        return IdempotentResponses.toEntity(topups.create(ClientIds.require(clientId),
                ClientIds.requireKey(idempotencyKey), request.walletId(), request.amount(), request.channel()));
    }

    @GetMapping("/{topupId}")
    public TopupView get(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long topupId) {
        return TopupView.of(topups.get(ClientIds.require(clientId), topupId));
    }
}
