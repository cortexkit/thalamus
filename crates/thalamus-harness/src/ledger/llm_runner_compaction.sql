-- What the compaction service needs from each stored entry, kept beside it so a model
-- step reads one small row instead of parsing the transcript. Each row describes its
-- own message (`facts`: the estimator's character count, the model a user message
-- names, a measured request, a provider overflow, whether it completes or settles a
-- turn) and the lineage up to and including it: `chars_through` sums the character
-- counts from ordinal 0, and each pointer column names the newest entry so far with
-- that property. A range's characters are then the difference of two rows, and any
-- prefix's newest model or measurement is one row away. `mid` and `parts` (per part,
-- in order: whether it is a tool part, and the estimator's character count for it) let
-- rendering and estimating a plan find the parts its edits name by message id, without
-- reading those messages.
CREATE TABLE harness_runner_entry_fact (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL, parts TEXT NOT NULL,
    chars_through INTEGER NOT NULL CHECK (chars_through >= 0),
    model_user INTEGER, marker_user INTEGER, path_entry INTEGER,
    reading INTEGER, overflow INTEGER, turn_user INTEGER,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE INDEX harness_runner_entry_fact_mid ON harness_runner_entry_fact(session_ref, lineage, mid);
-- Entries stored before this table existed get their rows from one explicit pass over
-- each lineage when the module opens the store.
