CREATE TABLE personal_notice (
    receipt INTEGER PRIMARY KEY AUTOINCREMENT,
    chat TEXT NOT NULL,
    caller TEXT NOT NULL,
    send_id TEXT NOT NULL,
    digest BLOB NOT NULL,
    text TEXT,
    label TEXT NOT NULL,
    source TEXT NOT NULL,
    modes TEXT NOT NULL,
    dedupe_key TEXT,
    expires_at_ms BLOB,
    message_id TEXT NOT NULL UNIQUE,
    handing_to TEXT,
    pi_offset INTEGER CHECK (pi_offset >= 0),
    process_identity TEXT,
    window_closed INTEGER NOT NULL DEFAULT 0,
    stored_id TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    ended_at_ms INTEGER,
    UNIQUE (chat, caller, send_id),
    CHECK (state IN ('pending','delivered','expired','retracted','superseded','gone')),
    CHECK ((state = 'pending') = (ended_at_ms IS NULL)),
    CHECK ((state = 'pending') = (text IS NOT NULL)),
    CHECK ((state = 'delivered') = (stored_id IS NOT NULL))
);

CREATE INDEX personal_notice_waiting ON personal_notice(chat, receipt) WHERE state = 'pending';
CREATE INDEX personal_notice_expiry ON personal_notice(expires_at_ms) WHERE state = 'pending' AND handing_to IS NULL;
CREATE INDEX personal_notice_dedupe ON personal_notice(chat, caller, dedupe_key)
    WHERE state = 'pending' AND handing_to IS NULL;
CREATE INDEX personal_notice_retention ON personal_notice(ended_at_ms)
    WHERE state <> 'delivered' AND ended_at_ms IS NOT NULL;

-- End waiting offers, but remove origins together with the chat that used them.
CREATE TRIGGER personal_notice_erase_chat AFTER DELETE ON personal_app_chat BEGIN
    DELETE FROM personal_notice WHERE chat = OLD.session AND state = 'delivered';
    UPDATE personal_notice SET state = 'gone', text = NULL, handing_to = NULL, pi_offset = NULL, process_identity = NULL,
        ended_at_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER)
    WHERE chat = OLD.session AND state = 'pending';
END;
