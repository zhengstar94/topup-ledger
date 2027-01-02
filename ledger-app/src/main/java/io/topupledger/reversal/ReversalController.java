package io.topupledger.reversal;

import io.topupledger.common.ClientIds;
import io.topupledger.idempotency.IdempotentResponses;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ReversalController {

    private final ReversalService reversals;

    public ReversalController(ReversalService reversals) {
        this.reversals = reversals;
    }

    @PostMapping("/api/topups/{topupId}/reversals")
    public ResponseEntity<String> create(@RequestHeader(ClientIds.HEADER) String clientId,
                                         @RequestHeader(ClientIds.IDEMPOTENCY_HEADER) String idempotencyKey,
                                         @PathVariable long topupId) {
        return IdempotentResponses.toEntity(reversals.create(ClientIds.require(clientId),
                ClientIds.requireKey(idempotencyKey), topupId));
    }

    @GetMapping("/api/reversals/{reversalId}")
    public ReversalView get(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long reversalId) {
        return reversals.get(ClientIds.require(clientId), reversalId);
    }

    /** Operator write action protected by {@code OpsAuthInterceptor} static Bearer token authentication (ADR-14). */
    @PostMapping("/api/ops/reversals/{reversalId}/retry")
    public ReversalView retry(@PathVariable long reversalId) {
        return reversals.retry(reversalId);
    }
}
