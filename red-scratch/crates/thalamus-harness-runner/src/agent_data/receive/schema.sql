CREATE TABLE runner_move_receive (
    session_ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    native_session TEXT NOT NULL UNIQUE,
    metadata TEXT NOT NULL,
    started INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE INDEX runner_move_receive_cut ON runner_move_receive(cut_id);
