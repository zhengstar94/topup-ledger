package io.topupledger.reconciliation;

import io.topupledger.common.OpsAuthInterceptor;
import io.topupledger.reconciliation.CaseService.CaseDetail;
import io.topupledger.reconciliation.CaseService.CaseView;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator API for handling reconciliation differences with a maker and a checker.
 * Write endpoints bind operator identity from the authenticated Bearer token (never trusting a
 * mismatched {@code X-Operator-Id} header). No endpoint here can change the ledger.
 */
@RestController
@RequestMapping("/api/ops/reconciliation/cases")
public class CaseController {

    public record VersionRequest(Long expectedVersion) {}

    public record NoteRequest(Long expectedVersion, String note) {}

    public record ReasonRequest(Long expectedVersion, String reason) {}

    public record ProposalRequest(Long expectedVersion, String classificationCode, String evidenceReference,
                                  String conclusion) {}

    private final CaseService service;

    public CaseController(CaseService service) {
        this.service = service;
    }

    @GetMapping
    public List<CaseView> cases(@RequestParam(required = false) String status,
                                @RequestParam(required = false) String judgmentType,
                                @RequestParam(required = false) Long batchId,
                                @RequestParam(required = false) String merchantReference) {
        return service.cases(status, judgmentType, batchId, merchantReference);
    }

    /** One case with its complete append-only history. */
    @GetMapping("/{caseId}")
    public CaseDetail detail(@PathVariable long caseId) {
        return service.detail(caseId);
    }

    @PostMapping("/{caseId}/claim")
    public CaseView claim(HttpServletRequest httpRequest, @PathVariable long caseId,
                          @RequestBody VersionRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.claim(caseId, CaseService.requireOperator(operatorId), request.expectedVersion());
    }

    @PostMapping("/{caseId}/notes")
    public CaseView note(HttpServletRequest httpRequest, @PathVariable long caseId,
                         @RequestBody NoteRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.note(caseId, CaseService.requireOperator(operatorId), request.expectedVersion(),
                request.note());
    }

    @PostMapping("/{caseId}/proposals")
    public CaseView propose(HttpServletRequest httpRequest, @PathVariable long caseId,
                            @RequestBody ProposalRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.propose(caseId, CaseService.requireOperator(operatorId), request.expectedVersion(),
                request.classificationCode(), request.evidenceReference(), request.conclusion());
    }

    @PostMapping("/{caseId}/reject")
    public CaseView reject(HttpServletRequest httpRequest, @PathVariable long caseId,
                           @RequestBody ReasonRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.reject(caseId, CaseService.requireOperator(operatorId), request.expectedVersion(),
                request.reason());
    }

    @PostMapping("/{caseId}/approve")
    public CaseView approve(HttpServletRequest httpRequest, @PathVariable long caseId,
                            @RequestBody VersionRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.approve(caseId, CaseService.requireOperator(operatorId), request.expectedVersion());
    }

    @PostMapping("/{caseId}/reopen")
    public CaseView reopen(HttpServletRequest httpRequest, @PathVariable long caseId,
                           @RequestBody ReasonRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.reopen(caseId, CaseService.requireOperator(operatorId), request.expectedVersion(),
                request.reason());
    }
}
