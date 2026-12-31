package io.topupledger.transfer;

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
@RequestMapping("/api/transfers")
public class TransferController {

    public record CreateTransferRequest(Long fromWalletId, Long toWalletId, Long amount) {}

    private final TransferService transfers;

    public TransferController(TransferService transfers) {
        this.transfers = transfers;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestHeader(ClientIds.HEADER) String clientId,
                                         @RequestHeader(ClientIds.IDEMPOTENCY_HEADER) String idempotencyKey,
                                         @RequestBody CreateTransferRequest request) {
        return IdempotentResponses.toEntity(transfers.create(ClientIds.require(clientId),
                ClientIds.requireKey(idempotencyKey), request.fromWalletId(), request.toWalletId(),
                request.amount()));
    }

    @GetMapping("/{transferId}")
    public TransferView get(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long transferId) {
        return transfers.get(ClientIds.require(clientId), transferId);
    }
}
