-- Whether chats of this store may get replies that keep their own section signs. A row says so.
-- An undo of an update goes back to the version that ran before, and versions before 0.1.8
-- refuse such a reply. The chain thalamus_head_backup came with 0.1.8 and is applied after this
-- one, so it is there only when 0.1.8 or a newer version has opened the store before. A store
-- without a chat is a new installation, which has no earlier version.
CREATE TABLE harness_runner_own_signs (
    allowed INTEGER PRIMARY KEY NOT NULL CHECK (allowed = 1)
);
INSERT INTO harness_runner_own_signs (allowed)
SELECT 1 WHERE EXISTS (
    SELECT 1 FROM cortexkit_schema_version WHERE namespace = 'thalamus_head_backup'
) OR NOT EXISTS (SELECT 1 FROM harness_runner_session);
