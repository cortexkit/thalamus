CREATE TABLE IF NOT EXISTS thalamus_block_order (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    orders TEXT NOT NULL,
    signature TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
