CREATE TABLE runner_move_cut (
    cut_id TEXT PRIMARY KEY NOT NULL,
    refs TEXT NOT NULL,
    step TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE runner_move_reply (
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut_id, op)
) WITHOUT ROWID;

CREATE TABLE runner_move_freeze (
    session_ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    runner_session TEXT NOT NULL,
    native_session TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX runner_move_freeze_cut ON runner_move_freeze (cut_id);
