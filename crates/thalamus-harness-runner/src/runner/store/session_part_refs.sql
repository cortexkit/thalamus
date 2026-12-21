-- Private to the writer connection. No chat bodies or plan text are copied.
CREATE TEMP TABLE IF NOT EXISTS part_snapshot(version INTEGER NOT NULL);
CREATE TEMP TABLE IF NOT EXISTS part_refs(
    session_ref TEXT NOT NULL, digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,digest)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS temp.part_owners ON part_refs(digest);
CREATE TEMP TABLE IF NOT EXISTS part_dirty(session_ref TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS part_candidates(digest TEXT PRIMARY KEY) WITHOUT ROWID;

CREATE TEMP TRIGGER IF NOT EXISTS part_session_insert AFTER INSERT ON main.harness_runner_session BEGIN
    INSERT INTO part_dirty VALUES (NEW.session_ref) ON CONFLICT DO NOTHING;
END;
CREATE TEMP TRIGGER IF NOT EXISTS part_session_update AFTER UPDATE OF record,session_ref ON main.harness_runner_session BEGIN
    INSERT INTO part_dirty VALUES (NEW.session_ref) ON CONFLICT DO NOTHING;
    INSERT INTO part_dirty SELECT OLD.session_ref WHERE OLD.session_ref != NEW.session_ref ON CONFLICT DO NOTHING;
END;
CREATE TEMP TRIGGER IF NOT EXISTS part_session_delete AFTER DELETE ON main.harness_runner_session BEGIN
    INSERT INTO part_dirty VALUES (OLD.session_ref) ON CONFLICT DO NOTHING;
END;
-- A plan can be written and replaced between two cleanups. Its first part
-- then has no entry in part_refs, but it must still be reclaimed.
CREATE TEMP TRIGGER IF NOT EXISTS part_insert AFTER INSERT ON main.harness_runner_session_part BEGIN
    INSERT INTO part_candidates VALUES (NEW.digest) ON CONFLICT DO NOTHING;
END;
