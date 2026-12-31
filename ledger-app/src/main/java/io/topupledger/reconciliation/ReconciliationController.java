package io.topupledger.reconciliation;

import io.topupledger.common.ClientIds;
import io.topupledger.reconciliation.ReconciliationService.BatchView;
import io.topupledger.reconciliation.ReconciliationService.ImportResult;
import io.topupledger.reconciliation.ReconciliationService.JudgmentDetail;
import io.topupledger.reconciliation.ReconciliationService.JudgmentView;
import io.topupledger.reconciliation.ReconciliationService.RejudgeResult;
import java.time.LocalDate;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operator API for reconciliation. Reports and tracks differences; never changes the ledger. */
@RestController
@RequestMapping("/api/ops/reconciliation")
public class ReconciliationController {

    public record ImportRequest(String channel, LocalDate settlementDay) {}

    public record TrackingRequest(String status, String note) {}

    private final ReconciliationService service;

    public ReconciliationController(ReconciliationService service) {
        this.service = service;
    }

    /** Downloads the channel's settlement file for the day and imports it. 201 for a new batch, 200 for a repeat. */
    @PostMapping("/batches")
    public ResponseEntity<ImportResult> importFile(@RequestHeader(ClientIds.HEADER) String clientId,
                                                   @RequestBody ImportRequest request) {
        ClientIds.require(clientId);
        ImportResult result = service.importFile(request.channel(), request.settlementDay());
        return ResponseEntity.status(result.duplicateImport() ? 200 : 201).body(result);
    }

    @GetMapping("/batches")
    public List<BatchView> batches(@RequestHeader(ClientIds.HEADER) String clientId,
                                   @RequestParam(required = false) String channel,
                                   @RequestParam(required = false) LocalDate settlementDay) {
        ClientIds.require(clientId);
        return service.batches(channel, settlementDay);
    }

    @GetMapping("/batches/{batchId}")
    public BatchView batch(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long batchId) {
        ClientIds.require(clientId);
        return service.batch(batchId);
    }

    @GetMapping("/batches/{batchId}/judgments")
    public List<JudgmentView> judgments(@RequestHeader(ClientIds.HEADER) String clientId,
                                        @PathVariable long batchId, @RequestParam(required = false) String type) {
        ClientIds.require(clientId);
        return service.judgments(batchId, type);
    }

    @PostMapping("/batches/{batchId}/rejudge")
    public RejudgeResult rejudge(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long batchId) {
        ClientIds.require(clientId);
        return service.rejudge(batchId);
    }

    /** One judgment with its history and the original file lines it is based on. */
    @GetMapping("/judgments/{judgmentId}")
    public JudgmentDetail judgment(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long judgmentId) {
        ClientIds.require(clientId);
        return service.judgmentDetail(judgmentId);
    }

    @PutMapping("/judgments/{judgmentId}/tracking")
    public JudgmentView track(@RequestHeader(ClientIds.HEADER) String clientId, @PathVariable long judgmentId,
                              @RequestBody TrackingRequest request) {
        ClientIds.require(clientId);
        return service.track(judgmentId, request.status(), request.note());
    }
}
