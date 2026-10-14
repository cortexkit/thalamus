CREATE TABLE harness_delivery (
    id TEXT PRIMARY KEY NOT NULL,
    session TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('accepted', 'handed_to_host', 'landed', 'not_sent', 'outcome_unknown')),
    receipt TEXT NOT NULL CHECK (json_extract(receipt, '$.state.state') = state),
    caller_namespace TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    UNIQUE (caller_namespace, caller_id)
);
CREATE TRIGGER harness_forward_only BEFORE UPDATE OF state ON harness_delivery
WHEN NOT (
    (OLD.state = 'accepted' AND NEW.state IN ('handed_to_host', 'not_sent')) OR
    (OLD.state = 'handed_to_host' AND NEW.state IN ('landed', 'not_sent', 'outcome_unknown')) OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'landed' AND json_extract(NEW.receipt, '$.state.evidence.evidence') = 'host_history')
)
BEGIN SELECT RAISE(ABORT, 'harness_invalid_transition'); END;
CREATE TABLE harness_outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    recipient TEXT NOT NULL,
    receipt TEXT NOT NULL,
    resolution INTEGER NOT NULL CHECK (resolution IN (0, 1)),
    acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0, 1))
);
CREATE TABLE harness_provider_target (
    provider TEXT NOT NULL,
    session TEXT NOT NULL,
    scope TEXT NOT NULL,
    PRIMARY KEY (provider, session, scope)
);
CREATE TABLE harness_emulated_steer (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_id TEXT NOT NULL UNIQUE REFERENCES harness_delivery(id),
    session TEXT NOT NULL,
    host_sequence INTEGER NOT NULL,
    record TEXT NOT NULL
);
