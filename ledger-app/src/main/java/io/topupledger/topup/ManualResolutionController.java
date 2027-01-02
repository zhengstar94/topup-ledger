package io.topupledger.topup;

import io.topupledger.common.OpsAuthInterceptor;
import io.topupledger.topup.ManualResolutionService.ProposalView;
import io.topupledger.topup.ManualResolutionService.ResolutionsResponse;
import io.topupledger.topup.ManualResolutionService.TodoItem;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator API for Maker-Checker manual resolution of top-ups flagged needs_manual_handling.
 * Write endpoints bind operator identity from the authenticated Bearer token (never trusting a
 * mismatched {@code X-Operator-Id} header).
 */
@RestController
@RequestMapping("/api/ops/topups")
public class ManualResolutionController {

    public record ProposeRequest(String targetStatus, String evidenceRef, String reason) {}

    public record VersionRequest(Long expectedVersion) {}

    public record RejectRequest(Long expectedVersion, String reason) {}

    private final ManualResolutionService service;

    public ManualResolutionController(ManualResolutionService service) {
        this.service = service;
    }

    @GetMapping("/manual-handling")
    public List<TodoItem> todos(@RequestParam(required = false) String status,
                                @RequestParam(required = false) Integer limit,
                                @RequestParam(required = false) Integer offset) {
        int effectiveLimit = limit == null ? 50 : limit;
        int effectiveOffset = offset == null ? 0 : offset;
        return service.todos(status, effectiveLimit, effectiveOffset);
    }

    @GetMapping("/{topupId}/manual-resolutions")
    public ResolutionsResponse resolutions(@PathVariable long topupId) {
        return service.resolutions(topupId);
    }

    @PostMapping("/{topupId}/manual-resolutions")
    @ResponseStatus(HttpStatus.CREATED)
    public ProposalView propose(HttpServletRequest httpRequest,
                                @PathVariable long topupId,
                                @RequestBody ProposeRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.propose(topupId, operatorId, request.targetStatus(), request.evidenceRef(),
                request.reason());
    }

    @PostMapping("/{topupId}/manual-resolutions/{id}/approve")
    public ProposalView approve(HttpServletRequest httpRequest,
                                @PathVariable long topupId,
                                @PathVariable long id,
                                @RequestBody VersionRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.approve(topupId, id, operatorId, request.expectedVersion());
    }

    @PostMapping("/{topupId}/manual-resolutions/{id}/reject")
    public ProposalView reject(HttpServletRequest httpRequest,
                               @PathVariable long topupId,
                               @PathVariable long id,
                               @RequestBody RejectRequest request) {
        String operatorId = OpsAuthInterceptor.requireOperator(httpRequest);
        return service.reject(topupId, id, operatorId, request.expectedVersion(), request.reason());
    }
}
