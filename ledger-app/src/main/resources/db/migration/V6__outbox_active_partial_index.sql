-- M9 Phase 2C: partial index on active outbox rows (PENDING/CLAIMED) ordered by id.
-- Keeps outbox_event_due_idx unchanged. Helps claim() skip historical SENT without planner forcing.
CREATE INDEX outbox_event_active_id_idx
    ON outbox_event (id)
    WHERE status IN ('PENDING', 'CLAIMED');
