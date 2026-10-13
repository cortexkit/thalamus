CREATE TABLE harness_agent_session (
    session TEXT PRIMARY KEY NOT NULL,
    record TEXT NOT NULL,
    native_path TEXT,
    baseline BLOB
);
CREATE TABLE harness_agent_move (
    cut TEXT PRIMARY KEY NOT NULL,
    step TEXT NOT NULL,
    refs TEXT
);
CREATE TABLE harness_agent_reply (
    cut TEXT NOT NULL,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut, op)
);
CREATE TABLE harness_agent_payload (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_probe (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_fence (
    session TEXT PRIMARY KEY NOT NULL,
    cut TEXT NOT NULL,
    holder TEXT
);
CREATE TABLE harness_agent_swap (active INTEGER NOT NULL CHECK (active IN (0, 1)));
INSERT INTO harness_agent_swap VALUES (0);
CREATE TRIGGER harness_agent_delivery_insert BEFORE INSERT ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_update BEFORE UPDATE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session IN (OLD.session, NEW.session))
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_delete BEFORE DELETE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_insert BEFORE INSERT ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_update BEFORE UPDATE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_delete BEFORE DELETE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
