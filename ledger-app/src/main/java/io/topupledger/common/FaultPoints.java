package io.topupledger.common;

/** Fixed, named fault-injection points. They do nothing unless ledger.fault-injection.enabled=true. */
public final class FaultPoints {

    private FaultPoints() {}

    /** Idempotency key claimed and committed, business work not started yet. */
    public static final String IDEMPOTENCY_AFTER_CLAIM = "idempotency.after-claim";
    /** PENDING top-up order committed, channel not called yet. */
    public static final String TOPUP_AFTER_ORDER_PERSISTED = "topup.after-order-persisted-before-channel-call";
    /** Inside the confirmation transaction: order + entries + balance written, outbox not yet. */
    public static final String TOPUP_CONFIRM_AFTER_LEDGER_BEFORE_OUTBOX = "topup.confirm.after-ledger-before-outbox";
    /** Inside the confirmation transaction: everything written, commit not issued yet. */
    public static final String TOPUP_CONFIRM_BEFORE_COMMIT = "topup.confirm.after-outbox-before-commit";
    /** Inside the transfer transaction: entries and source wallet written, destination wallet not yet. */
    public static final String TRANSFER_WRITING_SECOND_WALLET = "transfer.writing-second-wallet";
    /** Outbox relay: batch claimed and committed, nothing sent to Kafka yet. */
    public static final String OUTBOX_AFTER_CLAIM_BEFORE_PUBLISH = "outbox.after-claim-before-publish";
    /** Outbox relay: Kafka acknowledged the record, SENT not written yet. */
    public static final String OUTBOX_AFTER_KAFKA_ACK_BEFORE_MARK_SENT = "outbox.after-kafka-ack-before-mark-sent";
    /** Manual approval: proposal marked APPROVED in-memory/SQL, history row not yet inserted. */
    public static final String MANUAL_RESOLUTION_AFTER_APPROVE_BEFORE_HISTORY =
            "manual-resolution.after-approve-before-history";
}
