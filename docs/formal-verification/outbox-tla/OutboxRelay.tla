---------------------------- MODULE OutboxRelay ----------------------------
(***************************************************************************)
(* Minimal TLA+ model of the topup-ledger outbox relay and consumer        *)
(* Baseline: topup-ledger v1.0.0                                           *)
(*   tree   b6cb27f86ce5cb5c4e4b83abc27bc7fdf598de6a                       *)
(*   (Outbox relay SQL and state transitions are unchanged in v1.0.1.)     *)
(*                                                                         *)
(* 1 event, 2 workers. Consumer DB atomicity abstracts PostgreSQL.         *)
(* Lease-expiry park uses attempts >= MaxAttempts on locked candidates,    *)
(* not claim_token fencing (matches OutboxRelay.claim).                    *)
(* Real CHECK allows SENT to retain token; Java clears it — model clears.  *)
(* LeaseFieldConsistency: (status="CLAIMED") <=> (dbToken /= 0).           *)
(* No MaxCrashes: re-claim consumes attempts; bound is N.                  *)
(* No Kafka switching restriction. ProducerSendFail enabled when ~kafkaUp. *)
(***************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Workers,
  MaxAttempts,
  MaxReplays,
  MaxRedeliveries,
  EnforceTokenFencing

ASSUME
  /\ MaxAttempts \in Nat \ {0}
  /\ MaxReplays \in Nat
  /\ MaxRedeliveries \in Nat
  /\ EnforceTokenFencing \in BOOLEAN
  /\ Workers /= {}
  /\ IsFiniteSet(Workers)

N == MaxAttempts * (MaxReplays + 1)

VARIABLES
  status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
  wState, kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
  writebackViolated, violatedAfterReplay,
  sawLeasePark, sawReplayAfterPark,
  \* Strict at-least-once witness history (ghost variables; they never restrict behavior).
  \* witAcceptTok: claim token of the BrokerAccept made by the claim with att = MaxAttempts
  \*   in replay epoch 0 (the last automatic attempt before parking); 0 = none yet.
  \* witCopyCurrent: the delivery copy currently exposed to the consumer is that accepted copy
  \*   (cleared if a later BrokerAccept replaces it).
  \* witTimedOut: that same send (same token) ended by ProducerTimeoutAfterAccept.
  \* witParked: after that timeout, status entered NEEDS_MANUAL_REPLAY.
  \* witConsumedParked: after parking, while status = NEEDS_MANUAL_REPLAY and before
  \*   OperatorReplay, ConsumeCommit applied that copy (consumedCount 0 -> 1, activityCount = 1).
  \* witReplayed: OperatorReplay happened after witConsumedParked.
  \* witPostReplayAccept: after that replay, the current post-replay claim (tok = dbToken,
  \*   replayEpoch >= 1) did BrokerAccept, i.e. the replay delivered a new copy.
  \* witSecondConsumed: after that post-replay accept, ConsumeCommit raised consumedCount to 2.
  \* witSentAfterReplay: after that post-replay accept, status reached SENT.
  \* witnessReached: witSecondConsumed /\ witSentAfterReplay /\ consumedCount = 2 /\ activityCount = 1.
  witAcceptTok, witCopyCurrent, witTimedOut, witParked, witConsumedParked,
  witReplayed, witPostReplayAccept, witSecondConsumed, witSentAfterReplay, witnessReached

vars == << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
           wState, kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
           offsetCommitted, redeliveryBudget, consumedCount, activityCount,
           writebackViolated, violatedAfterReplay,
           sawLeasePark, sawReplayAfterPark,
           witAcceptTok, witCopyCurrent, witTimedOut, witParked, witConsumedParked,
           witReplayed, witPostReplayAccept, witSecondConsumed, witSentAfterReplay, witnessReached >>

PC == {"IDLE", "PRE_SEND", "IN_FLIGHT_ACCEPTED", "SEND_OK", "SEND_FAIL"}

IdleWorker == [pc |-> "IDLE", tok |-> 0, att |-> 0, replayEpoch |-> 0]

IsIdle(w) == wState[w].pc = "IDLE"
IsBusy(w) == wState[w].pc # "IDLE"

TypeOK ==
  /\ status \in {"PENDING", "CLAIMED", "SENT", "NEEDS_MANUAL_REPLAY"}
  /\ dbToken \in 0..N
  /\ attempts \in 0..MaxAttempts
  /\ leaseExpired \in BOOLEAN
  /\ retryDue \in BOOLEAN
  /\ replayCount \in 0..MaxReplays
  /\ nextToken \in 1..(N + 1)
  /\ kafkaUp \in BOOLEAN
  /\ brokerAccepted \in BOOLEAN
  /\ unackedDelivery \in BOOLEAN
  /\ dbCommittedForDelivery \in BOOLEAN
  /\ offsetCommitted \in BOOLEAN
  /\ redeliveryBudget \in 0..MaxRedeliveries
  /\ consumedCount \in {0, 1, 2}
  /\ activityCount \in 0..2
  /\ writebackViolated \in BOOLEAN
  /\ violatedAfterReplay \in BOOLEAN
  /\ witAcceptTok \in 0..N
  /\ witCopyCurrent \in BOOLEAN
  /\ witTimedOut \in BOOLEAN
  /\ witParked \in BOOLEAN
  /\ witConsumedParked \in BOOLEAN
  /\ witReplayed \in BOOLEAN
  /\ witPostReplayAccept \in BOOLEAN
  /\ witSecondConsumed \in BOOLEAN
  /\ witSentAfterReplay \in BOOLEAN
  /\ witnessReached \in BOOLEAN
  /\ sawLeasePark \in BOOLEAN
  /\ sawReplayAfterPark \in BOOLEAN
  /\ DOMAIN wState = Workers
  /\ \A w \in Workers :
        wState[w] \in [pc: PC, tok: 0..(N + 1), att: 0..MaxAttempts, replayEpoch: 0..MaxReplays]

Init ==
  /\ status = "PENDING"
  /\ dbToken = 0
  /\ attempts = 0
  /\ leaseExpired = FALSE
  /\ retryDue = TRUE
  /\ replayCount = 0
  /\ nextToken = 1
  /\ wState = [w \in Workers |-> IdleWorker]
  /\ kafkaUp = TRUE
  /\ brokerAccepted = FALSE
  /\ unackedDelivery = FALSE
  /\ dbCommittedForDelivery = FALSE
  /\ offsetCommitted = FALSE
  /\ redeliveryBudget = MaxRedeliveries
  /\ consumedCount = 0
  /\ activityCount = 0
  /\ writebackViolated = FALSE
  /\ violatedAfterReplay = FALSE
  /\ witAcceptTok = 0
  /\ witCopyCurrent = FALSE
  /\ witTimedOut = FALSE
  /\ witParked = FALSE
  /\ witConsumedParked = FALSE
  /\ witReplayed = FALSE
  /\ witPostReplayAccept = FALSE
  /\ witSecondConsumed = FALSE
  /\ witSentAfterReplay = FALSE
  /\ witnessReached = FALSE
  /\ sawLeasePark = FALSE
  /\ sawReplayAfterPark = FALSE

Claimable ==
  \/ (status = "PENDING" /\ retryDue)
  \/ (status = "CLAIMED" /\ leaseExpired)

ClaimOrPark(w) ==
  /\ IsIdle(w)
  /\ Claimable
  /\ IF attempts >= MaxAttempts THEN
       /\ status' = "NEEDS_MANUAL_REPLAY"
       /\ dbToken' = 0
       /\ leaseExpired' = FALSE
       /\ UNCHANGED << attempts, retryDue, replayCount, nextToken, wState >>
     ELSE
       /\ nextToken <= N
       /\ status' = "CLAIMED"
       /\ dbToken' = nextToken
       /\ nextToken' = nextToken + 1
       /\ attempts' = attempts + 1
       /\ leaseExpired' = FALSE
       /\ wState' = [wState EXCEPT ![w] =
            [pc |-> "PRE_SEND", tok |-> nextToken,
             att |-> attempts + 1, replayEpoch |-> replayCount]]
       /\ UNCHANGED << retryDue, replayCount >>
  /\ UNCHANGED << kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

ExpireLease ==
  /\ status = "CLAIMED"
  /\ ~leaseExpired
  /\ leaseExpired' = TRUE
  /\ UNCHANGED << status, dbToken, attempts, retryDue, replayCount, nextToken, wState,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

MakeRetryDue ==
  /\ status = "PENDING"
  /\ ~retryDue
  /\ retryDue' = TRUE
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, replayCount, nextToken, wState,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

BrokerAccept(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "PRE_SEND"
  /\ kafkaUp
  /\ brokerAccepted' = TRUE
  /\ unackedDelivery' = TRUE
  /\ dbCommittedForDelivery' = FALSE
  /\ offsetCommitted' = FALSE
  /\ redeliveryBudget' = MaxRedeliveries
  /\ wState' = [wState EXCEPT ![w].pc = "IN_FLIGHT_ACCEPTED"]
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  kafkaUp, consumedCount, activityCount, writebackViolated, violatedAfterReplay >>

ProducerAck(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "IN_FLIGHT_ACCEPTED"
  /\ wState' = [wState EXCEPT ![w].pc = "SEND_OK"]
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

ProducerTimeoutAfterAccept(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "IN_FLIGHT_ACCEPTED"
  /\ wState' = [wState EXCEPT ![w].pc = "SEND_FAIL"]
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

ProducerSendFail(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "PRE_SEND"
  /\ wState' = [wState EXCEPT ![w].pc = "SEND_FAIL"]
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

KafkaDown ==
  /\ kafkaUp
  /\ kafkaUp' = FALSE
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

KafkaUpAction ==
  /\ ~kafkaUp
  /\ kafkaUp' = TRUE
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

WorkerCrash(w) ==
  /\ IsBusy(w)
  /\ wState' = [wState EXCEPT ![w] = IdleWorker]
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

WriteBackGuard(w) ==
  /\ status = "CLAIMED"
  /\ (EnforceTokenFencing => dbToken = wState[w].tok)

WriteBackSent(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "SEND_OK"
  /\ IF WriteBackGuard(w) THEN
       /\ status' = "SENT"
       /\ dbToken' = 0
       /\ leaseExpired' = FALSE
       /\ writebackViolated' = (writebackViolated \/ (dbToken /= wState[w].tok))
       /\ violatedAfterReplay' =
            (violatedAfterReplay
             \/ ((dbToken /= wState[w].tok) /\ (wState[w].replayEpoch < replayCount)))
       /\ wState' = [wState EXCEPT ![w] = IdleWorker]
       /\ UNCHANGED << attempts, retryDue, replayCount, nextToken, kafkaUp, brokerAccepted,
                       unackedDelivery, dbCommittedForDelivery, offsetCommitted,
                       redeliveryBudget, consumedCount, activityCount >>
     ELSE
       /\ wState' = [wState EXCEPT ![w] = IdleWorker]
       /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                       kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                       offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                       writebackViolated, violatedAfterReplay >>

WriteBackFail(w) ==
  /\ IsBusy(w)
  /\ wState[w].pc = "SEND_FAIL"
  /\ IF WriteBackGuard(w) THEN
       /\ IF wState[w].att >= MaxAttempts THEN
            /\ status' = "NEEDS_MANUAL_REPLAY"
            /\ UNCHANGED retryDue
          ELSE
            /\ status' = "PENDING"
            /\ retryDue' = FALSE
       /\ dbToken' = 0
       /\ leaseExpired' = FALSE
       /\ writebackViolated' = (writebackViolated \/ (dbToken /= wState[w].tok))
       /\ violatedAfterReplay' =
            (violatedAfterReplay
             \/ ((dbToken /= wState[w].tok) /\ (wState[w].replayEpoch < replayCount)))
       /\ wState' = [wState EXCEPT ![w] = IdleWorker]
       /\ UNCHANGED << attempts, replayCount, nextToken, kafkaUp, brokerAccepted,
                       unackedDelivery, dbCommittedForDelivery, offsetCommitted,
                       redeliveryBudget, consumedCount, activityCount >>
     ELSE
       /\ wState' = [wState EXCEPT ![w] = IdleWorker]
       /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                       kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                       offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                       writebackViolated, violatedAfterReplay >>

OperatorReplay ==
  /\ status = "NEEDS_MANUAL_REPLAY"
  /\ replayCount < MaxReplays
  /\ status' = "PENDING"
  /\ attempts' = 0
  /\ retryDue' = TRUE
  /\ replayCount' = replayCount + 1
  /\ dbToken' = 0
  /\ leaseExpired' = FALSE
  /\ UNCHANGED << nextToken, wState, kafkaUp, brokerAccepted, unackedDelivery,
                  dbCommittedForDelivery, offsetCommitted, redeliveryBudget,
                  consumedCount, activityCount, writebackViolated, violatedAfterReplay >>

ConsumeCommit ==
  /\ unackedDelivery
  /\ ~dbCommittedForDelivery
  /\ IF consumedCount = 0 THEN
       /\ consumedCount' = 1
       /\ activityCount' = IF activityCount < 2 THEN activityCount + 1 ELSE 2
     ELSE
       /\ consumedCount' = 2
       /\ activityCount' = activityCount
  /\ dbCommittedForDelivery' = TRUE
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, kafkaUp, brokerAccepted, unackedDelivery, offsetCommitted,
                  redeliveryBudget, writebackViolated, violatedAfterReplay >>

ConsumeRollback ==
  /\ unackedDelivery
  /\ ~dbCommittedForDelivery
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, kafkaUp, brokerAccepted, unackedDelivery, dbCommittedForDelivery,
                  offsetCommitted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

CommitOffset ==
  /\ unackedDelivery
  /\ dbCommittedForDelivery
  /\ ~offsetCommitted
  /\ offsetCommitted' = TRUE
  /\ unackedDelivery' = FALSE
  /\ dbCommittedForDelivery' = FALSE
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, kafkaUp, brokerAccepted, redeliveryBudget, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

Redeliver ==
  \* Same-offset uncommitted redelivery (distinct from a new BrokerAccept copy).
  /\ brokerAccepted
  /\ ~offsetCommitted
  /\ redeliveryBudget > 0
  /\ unackedDelivery' = TRUE
  /\ dbCommittedForDelivery' = FALSE
  /\ offsetCommitted' = FALSE
  /\ redeliveryBudget' = redeliveryBudget - 1
  /\ UNCHANGED << status, dbToken, attempts, leaseExpired, retryDue, replayCount, nextToken,
                  wState, kafkaUp, brokerAccepted, consumedCount, activityCount,
                  writebackViolated, violatedAfterReplay >>

CoreNext ==
  \/ \E w \in Workers : ClaimOrPark(w)
  \/ ExpireLease
  \/ MakeRetryDue
  \/ \E w \in Workers : BrokerAccept(w)
  \/ \E w \in Workers : ProducerAck(w)
  \/ \E w \in Workers : ProducerTimeoutAfterAccept(w)
  \/ \E w \in Workers : ProducerSendFail(w)
  \/ KafkaDown
  \/ KafkaUpAction
  \/ \E w \in Workers : WorkerCrash(w)
  \/ \E w \in Workers : WriteBackSent(w)
  \/ \E w \in Workers : WriteBackFail(w)
  \/ OperatorReplay
  \/ ConsumeCommit
  \/ ConsumeRollback
  \/ CommitOffset
  \/ Redeliver

\* Detect ClaimOrPark park branch: status CLAIMED/PENDING -> NEEDS_MANUAL_REPLAY
\* while some idle worker claims and attempts already >= MaxAttempts (no new token).
ParkedByClaim ==
  \* True only for ClaimOrPark park branch (wState unchanged).
  \* WriteBackFail-to-NEEDS_MANUAL_REPLAY also clears the token but changes wState.
  /\ status \in {"PENDING", "CLAIMED"}
  /\ status' = "NEEDS_MANUAL_REPLAY"
  /\ dbToken' = 0
  /\ attempts' = attempts
  /\ nextToken' = nextToken
  /\ attempts >= MaxAttempts
  /\ wState' = wState

\* ---- Strict witness history update (deterministic; ghost only) ----
AcceptBy(w) ==
  /\ wState[w].pc = "PRE_SEND"
  /\ wState'[w].pc = "IN_FLIGHT_ACCEPTED"

AnyAccept == \E w \in Workers : AcceptBy(w)

\* BrokerAccept by the claim whose attempt number is MaxAttempts, in replay epoch 0.
LastAttemptAccept ==
  \E w \in Workers : AcceptBy(w) /\ wState[w].att = MaxAttempts /\ wState[w].replayEpoch = 0

LastAttemptAcceptTok ==
  wState[CHOOSE w \in Workers : AcceptBy(w) /\ wState[w].att = MaxAttempts /\ wState[w].replayEpoch = 0].tok

\* ProducerTimeoutAfterAccept by the worker holding the recorded last-attempt token.
LastAttemptTimeout ==
  /\ witAcceptTok /= 0
  /\ \E w \in Workers :
       /\ wState[w].tok = witAcceptTok
       /\ wState[w].pc = "IN_FLIGHT_ACCEPTED"
       /\ wState'[w].pc = "SEND_FAIL"

EnterPark == status /= "NEEDS_MANUAL_REPLAY" /\ status' = "NEEDS_MANUAL_REPLAY"

\* ConsumeCommit while parked, before replay, of the still-current last-attempt copy,
\* taking consumedCount from 0 to 1 and activityCount to 1.
ParkedConsumeOfLastCopy ==
  /\ status = "NEEDS_MANUAL_REPLAY"
  /\ replayCount = 0
  /\ witCopyCurrent
  /\ consumedCount = 0
  /\ consumedCount' = 1
  /\ activityCount' = 1
  /\ ~dbCommittedForDelivery
  /\ dbCommittedForDelivery'

ReplayStep ==
  /\ status = "NEEDS_MANUAL_REPLAY"
  /\ status' = "PENDING"
  /\ replayCount' = replayCount + 1

\* BrokerAccept after replay by the current post-replay claim.
PostReplayAcceptStep ==
  \E w \in Workers :
    /\ AcceptBy(w)
    /\ wState[w].replayEpoch >= 1
    /\ wState[w].tok = dbToken

SecondConsumeStep == consumedCount' = 2 /\ consumedCount < 2 /\ activityCount' = 1

WitnessUpdate ==
  /\ witAcceptTok' = (IF LastAttemptAccept THEN LastAttemptAcceptTok ELSE witAcceptTok)
  /\ witCopyCurrent' =
       (IF LastAttemptAccept THEN TRUE
        ELSE IF AnyAccept THEN FALSE
        ELSE witCopyCurrent)
  /\ witTimedOut' = (witTimedOut \/ LastAttemptTimeout)
  /\ witParked' = (witParked \/ (witTimedOut /\ EnterPark))
  /\ witConsumedParked' = (witConsumedParked \/ (witParked /\ ParkedConsumeOfLastCopy))
  /\ witReplayed' = (witReplayed \/ (witConsumedParked /\ ReplayStep))
  /\ witPostReplayAccept' = (witPostReplayAccept \/ (witReplayed /\ PostReplayAcceptStep))
  /\ witSecondConsumed' = (witSecondConsumed \/ (witPostReplayAccept /\ SecondConsumeStep))
  /\ witSentAfterReplay' = (witSentAfterReplay \/ (witPostReplayAccept /\ status' = "SENT"))
  /\ witnessReached' =
       (witnessReached
        \/ (witSecondConsumed'
            /\ witSentAfterReplay'
            /\ status' = "SENT"
            /\ consumedCount' = 2
            /\ activityCount' = 1))
  /\ sawLeasePark' = (sawLeasePark \/ ParkedByClaim)
  /\ sawReplayAfterPark' =
       (sawReplayAfterPark
        \/ (sawLeasePark /\ status = "NEEDS_MANUAL_REPLAY" /\ status' = "PENDING"
            /\ replayCount' = replayCount + 1))

Next ==
  /\ CoreNext
  /\ WitnessUpdate

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
OwnershipOK == ~writebackViolated
SentMonotonic == [][status = "SENT" => status' = "SENT"]_vars
LeaseFieldConsistency == (status = "CLAIMED") <=> (dbToken /= 0)
P1 == OwnershipOK /\ LeaseFieldConsistency

P2 ==
  /\ activityCount <= 1
  /\ (activityCount = 1) <=> (consumedCount >= 1)

SafetyInv == TypeOK /\ P1 /\ P2

P3 == <> (status \in {"SENT", "NEEDS_MANUAL_REPLAY"})

ClaimOrParkW(w) == ClaimOrPark(w) /\ WitnessUpdate
ExpireLeaseW == ExpireLease /\ WitnessUpdate
MakeRetryDueW == MakeRetryDue /\ WitnessUpdate
BrokerAcceptW(w) == BrokerAccept(w) /\ WitnessUpdate
ProducerSendFailW(w) == ProducerSendFail(w) /\ WitnessUpdate
ProducerAckW(w) == ProducerAck(w) /\ WitnessUpdate
ProducerTimeoutAfterAcceptW(w) == ProducerTimeoutAfterAccept(w) /\ WitnessUpdate
WriteBackSentW(w) == WriteBackSent(w) /\ WitnessUpdate
WriteBackFailW(w) == WriteBackFail(w) /\ WitnessUpdate

LivenessSpec ==
  Spec
  /\ WF_vars(\E w \in Workers : ClaimOrParkW(w))
  /\ WF_vars(ExpireLeaseW)
  /\ WF_vars(MakeRetryDueW)
  /\ (\A w \in Workers :
        /\ WF_vars(BrokerAcceptW(w) \/ ProducerSendFailW(w))
        /\ WF_vars(ProducerAckW(w) \/ ProducerTimeoutAfterAcceptW(w))
        /\ WF_vars(WriteBackSentW(w) \/ WriteBackFailW(w)))

NegA_Inv == ~writebackViolated
NegB_Inv == ~violatedAfterReplay
NegB_StrictInv == ~(violatedAfterReplay /\ sawLeasePark /\ sawReplayAfterPark)
WitnessInv == ~witnessReached

=============================================================================
