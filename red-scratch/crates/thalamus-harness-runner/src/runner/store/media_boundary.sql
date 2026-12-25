CREATE TABLE harness_runner_media_boundary (
    session_ref TEXT PRIMARY KEY,
    ordinal INTEGER NOT NULL CHECK(ordinal >= 0)
) WITHOUT ROWID;

-- Preserve the boundary previously stored in experimental session records.
INSERT INTO harness_runner_media_boundary(session_ref, ordinal)
SELECT session_ref, json_extract(record, '$.media_size_boundary')
FROM harness_runner_session
WHERE json_type(record, '$.media_size_boundary') = 'integer'
    AND json_extract(record, '$.media_size_boundary') >= 0
    AND json_extract(record, '$.ended_reason') IS NULL
    AND json_extract(record, '$.expired_at') IS NULL;
