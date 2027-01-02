package io.topupledger.topup;

import io.topupledger.common.ApiException;
import io.topupledger.common.FaultInjector;
import io.topupledger.common.FaultPoints;
import io.topupledger.topup.ChannelClient.InquiryState;
import io.topupledger.topup.ChannelConfirmationService.Result;
import io.topupledger.topup.ManualResolutionStore.EvidenceSnapshot;
import io.topupledger.topup.ManualResolutionStore.History;
import io.topupledger.topup.ManualResolutionStore.Proposal;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Maker-Checker manual resolution for top-ups flagged {@code needs_manual_handling}. Channel HTTP is
 * never performed while a database transaction or row lock is held.
 */
@Service
public class ManualResolutionService {

    public static final String OPERATOR_HEADER = "X-Operator-Id";
    private static final Pattern OPERATOR = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._@-]{0,63}");

    public record ProposalView(
            long id,
            long topupId,
            String status,
            long version,
            String makerId,
            String checkerId,
            String targetStatus,
            String evidenceChannel,
            String evidenceMerchantReference,
            String evidenceCurrency,
            long evidenceAmount,
            String evidenceChannelStatus,
            String evidenceChannelTxnId,
            Instant evidenceCompletedAt,
            String evidenceCompletedAtRaw,
            Instant evidenceCollectedAt,
            String evidenceRef,
            String reason,
            String rejectReason,
            Instant approvedAt,
            Instant rejectedAt,
            Instant supersededAt,
            Instant createdAt,
            Instant updatedAt,
            String executedDbRole) {}

    public record HistoryView(
            long id,
            long resolutionId,
            long topupId,
            String action,
            String oldStatus,
            String newStatus,
            String actorType,
            String actorId,
            long resolutionVersion,
            String targetStatus,
            String evidenceChannelStatus,
            Long evidenceAmount,
            String evidenceChannelTxnId,
            Instant evidenceCompletedAt,
            String evidenceRef,
            String reason,
            String result,
            String executedDbRole,
            Instant occurredAt) {}

    public record TodoItem(
            long topupId,
            String merchantReference,
            String channel,
            long walletId,
            long amount,
            String currency,
            String status,
            boolean needsManualHandling,
            int resendCount,
            ProposalView latestProposal) {}

    public record ResolutionsResponse(long topupId, List<ProposalView> proposals, List<HistoryView> history) {}

    private final TopupRepository orders;
    private final ChannelClient channel;
    private final ChannelConfirmationService confirmations;
    private final ManualResolutionStore store;
    private final FaultInjector faults;
    private final Clock clock;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public ManualResolutionService(TopupRepository orders, ChannelClient channel,
                                   ChannelConfirmationService confirmations, ManualResolutionStore store,
                                   FaultInjector faults, Clock clock, JdbcTemplate jdbc,
                                   PlatformTransactionManager txManager) {
        this.orders = orders;
        this.channel = channel;
        this.confirmations = confirmations;
        this.store = store;
        this.faults = faults;
        this.clock = clock;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(txManager);
    }

    public static String requireOperator(String operatorId) {
        if (operatorId == null || !OPERATOR.matcher(operatorId.trim()).matches()) {
            throw ApiException.badRequest("INVALID_OPERATOR_ID",
                    OPERATOR_HEADER + " must be 1..64 characters of letters, digits, '.', '_', '@' or '-'");
        }
        return operatorId.trim();
    }

    public List<TodoItem> todos(String status, int limit, int offset) {
        String effectiveStatus = status == null || status.isBlank() ? "PENDING" : status;
        if (!List.of("PENDING", "SUCCEEDED", "FAILED").contains(effectiveStatus)) {
            throw ApiException.badRequest("INVALID_STATUS", "status must be PENDING, SUCCEEDED or FAILED");
        }
        if (limit < 1 || limit > 200) {
            throw ApiException.badRequest("INVALID_LIMIT", "limit must be 1..200");
        }
        if (offset < 0) {
            throw ApiException.badRequest("INVALID_OFFSET", "offset must be >= 0");
        }
        List<Map<String, Object>> rows = jdbc.queryForList(
                """
                SELECT id, merchant_reference, channel, wallet_id, amount, currency, status,
                       needs_manual_handling, resend_count
                  FROM topup_order
                 WHERE needs_manual_handling = TRUE AND status = ?
                 ORDER BY id
                 LIMIT ? OFFSET ?
                """,
                effectiveStatus, limit, offset);
        List<TodoItem> items = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            long topupId = ((Number) row.get("id")).longValue();
            ProposalView latest = store.latestForTopup(topupId).map(this::toView).orElse(null);
            items.add(new TodoItem(
                    topupId,
                    (String) row.get("merchant_reference"),
                    (String) row.get("channel"),
                    ((Number) row.get("wallet_id")).longValue(),
                    ((Number) row.get("amount")).longValue(),
                    (String) row.get("currency"),
                    (String) row.get("status"),
                    Boolean.TRUE.equals(row.get("needs_manual_handling")),
                    ((Number) row.get("resend_count")).intValue(),
                    latest));
        }
        return items;
    }

    public ResolutionsResponse resolutions(long topupId) {
        requireOrderExists(topupId);
        return new ResolutionsResponse(
                topupId,
                store.listForTopup(topupId).stream().map(this::toView).toList(),
                store.historyForTopup(topupId).stream().map(this::toHistoryView).toList());
    }

    public ProposalView propose(long topupId, String makerId, String targetStatus, String evidenceRef,
                                String reason) {
        String maker = requireOperator(makerId);
        String target = requireTarget(targetStatus);
        if (reason == null || reason.isBlank()) {
            throw ApiException.badRequest("INVALID_REASON", "reason is required");
        }
        TopupOrder orderProbe = requireOrderExists(topupId);
        requireEligible(orderProbe);
        EvidenceSnapshot evidence = collectTerminalEvidence(orderProbe, target);

        Long id = tx.execute(status -> {
            TopupOrder order = orders.lock(topupId).orElseThrow(() ->
                    ApiException.notFound("TOPUP_NOT_FOUND", "top-up " + topupId + " not found"));
            requireEligible(order);
            bindEvidenceToOrder(order, evidence);
            if (store.lockPendingByTopupId(topupId).isPresent()) {
                throw ApiException.conflict("PENDING_PROPOSAL_EXISTS",
                        "top-up already has a PENDING_APPROVAL proposal");
            }
            return store.insertProposed(topupId, maker, target, evidence, evidenceRef, reason.trim());
        });
        return toView(store.findById(id).orElseThrow());
    }

    public ProposalView approve(long topupId, long proposalId, String checkerId, Long expectedVersion) {
        String checker = requireOperator(checkerId);
        if (expectedVersion == null || expectedVersion < 1) {
            throw ApiException.badRequest("INVALID_VERSION", "expectedVersion is required");
        }
        TopupOrder orderProbe = requireOrderExists(topupId);
        Proposal pendingProbe = store.findById(proposalId).orElseThrow(() ->
                ApiException.notFound("PROPOSAL_NOT_FOUND", "proposal " + proposalId + " not found"));
        if (pendingProbe.topupId() != topupId) {
            throw ApiException.conflict("PROPOSAL_TOPUP_MISMATCH",
                    "proposal does not belong to top-up " + topupId);
        }
        if (!"PENDING_APPROVAL".equals(pendingProbe.status())) {
            throw ApiException.conflict("PROPOSAL_NOT_PENDING", "proposal is " + pendingProbe.status());
        }
        if (pendingProbe.version() != expectedVersion) {
            throw ApiException.conflict("VERSION_CONFLICT",
                    "expected version " + expectedVersion + " but was " + pendingProbe.version());
        }
        if (pendingProbe.makerId().equals(checker)) {
            throw ApiException.forbidden("SELF_APPROVAL_FORBIDDEN",
                    "checker must be different from maker (demo separation of duties only)");
        }

        EvidenceSnapshot evidence = collectTerminalEvidenceForApproval(orderProbe);
        if (!sameSnapshot(pendingProbe, evidence)) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_DRIFT",
                    "channel evidence no longer matches the proposal snapshot");
        }

        tx.executeWithoutResult(status -> {
            TopupOrder order = orders.lock(topupId).orElseThrow(() ->
                    ApiException.notFound("TOPUP_NOT_FOUND", "top-up " + topupId + " not found"));
            Proposal proposal = store.lockById(proposalId).orElseThrow(() ->
                    ApiException.notFound("PROPOSAL_NOT_FOUND", "proposal " + proposalId + " not found"));
            if (proposal.topupId() != topupId) {
                throw ApiException.conflict("PROPOSAL_TOPUP_MISMATCH",
                        "proposal does not belong to top-up " + topupId);
            }
            if (!"PENDING_APPROVAL".equals(proposal.status())) {
                throw ApiException.conflict("PROPOSAL_NOT_PENDING", "proposal is " + proposal.status());
            }
            if (proposal.version() != expectedVersion) {
                throw ApiException.conflict("VERSION_CONFLICT",
                        "expected version " + expectedVersion + " but was " + proposal.version());
            }
            if (proposal.makerId().equals(checker)) {
                throw ApiException.forbidden("SELF_APPROVAL_FORBIDDEN",
                        "checker must be different from maker");
            }
            if (order.status() != TopupStatus.PENDING || !order.needsManualHandling()) {
                throw ApiException.conflict("ORDER_NOT_ELIGIBLE",
                        "order is no longer eligible for manual resolution");
            }
            bindEvidenceToOrder(order, evidence);

            ChannelConfirmation confirmation = new ChannelConfirmation(
                    order.channel(),
                    order.merchantReference(),
                    TopupStatus.valueOf(proposal.targetStatus()),
                    evidence.amount(),
                    evidence.channelTxnId(),
                    evidence.completedAt(),
                    "MANUAL_RESOLUTION");
            Result result = confirmations.apply(confirmation);
            boolean ok = ("SUCCEEDED".equals(proposal.targetStatus()) && result == Result.APPLIED_SUCCEEDED)
                    || ("FAILED".equals(proposal.targetStatus()) && result == Result.APPLIED_FAILED);
            if (!ok) {
                throw ApiException.conflict("ORDER_ALREADY_TERMINAL",
                        "channel confirmation result was " + result + " for target " + proposal.targetStatus());
            }

            store.markApproved(proposalId, expectedVersion, checker);
            faults.hit(FaultPoints.MANUAL_RESOLUTION_AFTER_APPROVE_BEFORE_HISTORY);
            store.appendHistory(proposalId, topupId, "APPROVED", "PENDING_APPROVAL", "APPROVED",
                    "OPERATOR", checker, expectedVersion + 1, proposal.targetStatus(), evidence,
                    proposal.evidenceRef(), proposal.reason(), result.name());
        });
        return toView(store.findById(proposalId).orElseThrow());
    }

    public ProposalView reject(long topupId, long proposalId, String operatorId, Long expectedVersion,
                               String reason) {
        String operator = requireOperator(operatorId);
        if (expectedVersion == null || expectedVersion < 1) {
            throw ApiException.badRequest("INVALID_VERSION", "expectedVersion is required");
        }
        if (reason == null || reason.isBlank()) {
            throw ApiException.badRequest("INVALID_REASON", "reason is required");
        }
        requireOrderExists(topupId);
        tx.executeWithoutResult(status -> {
            orders.lock(topupId).orElseThrow(() ->
                    ApiException.notFound("TOPUP_NOT_FOUND", "top-up " + topupId + " not found"));
            Proposal proposal = store.lockById(proposalId).orElseThrow(() ->
                    ApiException.notFound("PROPOSAL_NOT_FOUND", "proposal " + proposalId + " not found"));
            if (proposal.topupId() != topupId) {
                throw ApiException.conflict("PROPOSAL_TOPUP_MISMATCH",
                        "proposal does not belong to top-up " + topupId);
            }
            if (!"PENDING_APPROVAL".equals(proposal.status())) {
                throw ApiException.conflict("PROPOSAL_NOT_PENDING", "proposal is " + proposal.status());
            }
            if (proposal.version() != expectedVersion) {
                throw ApiException.conflict("VERSION_CONFLICT",
                        "expected version " + expectedVersion + " but was " + proposal.version());
            }
            store.markRejected(proposalId, expectedVersion, operator, reason.trim());
            store.appendHistory(proposalId, topupId, "REJECTED", "PENDING_APPROVAL", "REJECTED",
                    "OPERATOR", operator, expectedVersion + 1, proposal.targetStatus(),
                    snapshotFrom(proposal), proposal.evidenceRef(), reason.trim(), "REJECTED");
        });
        return toView(store.findById(proposalId).orElseThrow());
    }

    /**
     * Approval-time collection: parse a strict terminal answer bound to order identity, but leave
     * amount/txn/completedAt differences to {@link #sameSnapshot} so callers get
     * CHANNEL_EVIDENCE_DRIFT rather than INCONCLUSIVE when the channel answer changed.
     */
    private EvidenceSnapshot collectTerminalEvidenceForApproval(TopupOrder order) {
        ChannelEvidenceParser.Parsed parsed = channel.inquireStrict(order.channel(), order.merchantReference());
        Instant collectedAt = clock.instant();
        if (parsed.state() != InquiryState.SUCCEEDED && parsed.state() != InquiryState.FAILED) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "channel evidence is not a terminal SUCCEEDED/FAILED answer: " + parsed.detail());
        }
        if (parsed.amount() == null || parsed.completedAt() == null) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "terminal evidence requires amount and completedAt");
        }
        if (parsed.state() == InquiryState.SUCCEEDED
                && (parsed.channelTxnId() == null || parsed.channelTxnId().isBlank())) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "SUCCEEDED evidence requires a non-empty channelTxnId");
        }
        if (parsed.channel() == null || parsed.merchantReference() == null || parsed.currency() == null) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "evidence must include channel, merchantReference and currency");
        }
        if (!parsed.channel().equals(order.channel())
                || !parsed.merchantReference().equals(order.merchantReference())
                || !parsed.currency().equals(order.currency())) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "evidence identity does not match the top-up order");
        }
        return new EvidenceSnapshot(
                parsed.channel(),
                parsed.merchantReference(),
                parsed.currency(),
                parsed.amount(),
                parsed.state().name(),
                parsed.channelTxnId(),
                parsed.completedAt(),
                parsed.completedAt().toString(),
                collectedAt);
    }

    private EvidenceSnapshot collectTerminalEvidence(TopupOrder order, String targetStatus) {
        ChannelEvidenceParser.Parsed parsed = channel.inquireStrict(order.channel(), order.merchantReference());
        Instant collectedAt = clock.instant();
        if (parsed.state() != InquiryState.SUCCEEDED && parsed.state() != InquiryState.FAILED) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "channel evidence is not a terminal SUCCEEDED/FAILED answer: " + parsed.detail());
        }
        if (!parsed.state().name().equals(targetStatus)) {
            throw ApiException.conflict("EVIDENCE_STATUS_MISMATCH",
                    "channel state " + parsed.state() + " does not match targetStatus " + targetStatus);
        }
        if (parsed.amount() == null || parsed.completedAt() == null) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "terminal evidence requires amount and completedAt");
        }
        if (parsed.state() == InquiryState.SUCCEEDED
                && (parsed.channelTxnId() == null || parsed.channelTxnId().isBlank())) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "SUCCEEDED evidence requires a non-empty channelTxnId");
        }
        if (parsed.channel() == null || parsed.merchantReference() == null || parsed.currency() == null) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "evidence must include channel, merchantReference and currency");
        }
        if (!parsed.channel().equals(order.channel())
                || !parsed.merchantReference().equals(order.merchantReference())
                || !parsed.currency().equals(order.currency())) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "evidence identity does not match the top-up order");
        }
        if (parsed.amount() != order.amount()) {
            throw ApiException.conflict("EVIDENCE_AMOUNT_MISMATCH",
                    "evidence amount does not equal the order amount");
        }
        if (order.channelTxnId() != null && parsed.channelTxnId() != null
                && !order.channelTxnId().equals(parsed.channelTxnId())) {
            throw ApiException.conflict("EVIDENCE_TXN_ID_CONFLICT",
                    "evidence channelTxnId contradicts the order's existing channelTxnId");
        }
        return new EvidenceSnapshot(
                parsed.channel(),
                parsed.merchantReference(),
                parsed.currency(),
                parsed.amount(),
                parsed.state().name(),
                parsed.channelTxnId(),
                parsed.completedAt(),
                parsed.completedAt().toString(),
                collectedAt);
    }

    private void bindEvidenceToOrder(TopupOrder order, EvidenceSnapshot evidence) {
        if (!evidence.channel().equals(order.channel())
                || !evidence.merchantReference().equals(order.merchantReference())
                || !evidence.currency().equals(order.currency())
                || evidence.amount() != order.amount()) {
            throw ApiException.conflict("CHANNEL_EVIDENCE_INCONCLUSIVE",
                    "evidence no longer binds to the locked order");
        }
        if (order.channelTxnId() != null && evidence.channelTxnId() != null
                && !order.channelTxnId().equals(evidence.channelTxnId())) {
            throw ApiException.conflict("EVIDENCE_TXN_ID_CONFLICT",
                    "locked order channelTxnId contradicts evidence");
        }
    }

    private boolean sameSnapshot(Proposal proposal, EvidenceSnapshot evidence) {
        return proposal.evidenceChannel().equals(evidence.channel())
                && proposal.evidenceMerchantReference().equals(evidence.merchantReference())
                && proposal.evidenceCurrency().equals(evidence.currency())
                && proposal.evidenceAmount() == evidence.amount()
                && proposal.evidenceChannelStatus().equals(evidence.channelStatus())
                && nullableEquals(proposal.evidenceChannelTxnId(), evidence.channelTxnId())
                && proposal.evidenceCompletedAtRaw().equals(evidence.completedAtRaw());
    }

    private static boolean nullableEquals(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }

    private void requireEligible(TopupOrder order) {
        if (order.status() != TopupStatus.PENDING || !order.needsManualHandling()) {
            throw ApiException.conflict("ORDER_NOT_ELIGIBLE",
                    "only PENDING orders with needs_manual_handling=true may enter manual resolution");
        }
    }

    private TopupOrder requireOrderExists(long topupId) {
        return orders.find(topupId).orElseThrow(() ->
                ApiException.notFound("TOPUP_NOT_FOUND", "top-up " + topupId + " not found"));
    }

    private static String requireTarget(String targetStatus) {
        if (targetStatus == null || !(targetStatus.equals("SUCCEEDED") || targetStatus.equals("FAILED"))) {
            throw ApiException.badRequest("INVALID_TARGET_STATUS", "targetStatus must be SUCCEEDED or FAILED");
        }
        return targetStatus;
    }

    private EvidenceSnapshot snapshotFrom(Proposal p) {
        return new EvidenceSnapshot(
                p.evidenceChannel(), p.evidenceMerchantReference(), p.evidenceCurrency(), p.evidenceAmount(),
                p.evidenceChannelStatus(), p.evidenceChannelTxnId(), p.evidenceCompletedAt(),
                p.evidenceCompletedAtRaw(), p.evidenceCollectedAt());
    }

    private ProposalView toView(Proposal p) {
        return new ProposalView(
                p.id(), p.topupId(), p.status(), p.version(), p.makerId(), p.checkerId(), p.targetStatus(),
                p.evidenceChannel(), p.evidenceMerchantReference(), p.evidenceCurrency(), p.evidenceAmount(),
                p.evidenceChannelStatus(), p.evidenceChannelTxnId(), p.evidenceCompletedAt(),
                p.evidenceCompletedAtRaw(), p.evidenceCollectedAt(), p.evidenceRef(), p.reason(), p.rejectReason(),
                p.approvedAt(), p.rejectedAt(), p.supersededAt(), p.createdAt(), p.updatedAt(), p.executedDbRole());
    }

    private HistoryView toHistoryView(History h) {
        return new HistoryView(
                h.id(), h.resolutionId(), h.topupId(), h.action(), h.oldStatus(), h.newStatus(), h.actorType(),
                h.actorId(), h.resolutionVersion(), h.targetStatus(), h.evidenceChannelStatus(),
                h.evidenceAmount(), h.evidenceChannelTxnId(), h.evidenceCompletedAt(), h.evidenceRef(),
                h.reason(), h.result(), h.executedDbRole(), h.occurredAt());
    }
}
