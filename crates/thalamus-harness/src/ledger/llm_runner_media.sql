-- What a `media: "descriptors"` read serves for each entry, computed once from the
-- entry's full bytes when it is stored, so a read never decodes or hashes a payload
-- again: the message and part content digests, the message with its media and large
-- payloads already replaced by references (`base`), and the references of its smaller
-- payloads for the per-message budget fallback (`optional`, empty unless the message
-- is near the budget). `parts` also keeps each part's tag kind, which the read's tag
-- rows need and which the described part no longer shows. The body goes last, as in
-- harness_runner_entry.
CREATE TABLE harness_runner_entry_media (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    digest TEXT NOT NULL, parts TEXT NOT NULL, optional TEXT NOT NULL,
    base_bytes INTEGER NOT NULL CHECK (base_bytes > 0),
    base TEXT NOT NULL CHECK (length(CAST(base AS BLOB)) = base_bytes),
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
