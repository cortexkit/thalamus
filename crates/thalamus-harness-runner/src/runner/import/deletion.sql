CREATE TABLE thalamus_import_deletion (
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    deletions INTEGER NOT NULL CHECK (typeof(deletions) = 'integer' AND deletions > 0),
    PRIMARY KEY (harness, session)
) WITHOUT ROWID;

CREATE TABLE thalamus_import_pending_release (
    session_ref_new TEXT PRIMARY KEY NOT NULL REFERENCES thalamus_import_installed(session_ref_new) ON DELETE CASCADE,
    released_at_ms INTEGER NOT NULL CHECK (released_at_ms >= 0)
) WITHOUT ROWID;

-- A rollback build can still finish deleting an admitted chat. Keep its count even
-- when the build that removes the installed record doesn't know about re-imports.
CREATE TRIGGER thalamus_import_count_deletion AFTER DELETE ON thalamus_import_installed
BEGIN
    INSERT INTO thalamus_import_deletion (harness, session, deletions)
    VALUES (OLD.harness, OLD.session, 1)
    ON CONFLICT (harness, session) DO UPDATE SET deletions=deletions+1;
END;
