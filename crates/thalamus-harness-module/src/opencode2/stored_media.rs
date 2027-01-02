//! Find assistant rows that may hold inline tool-result media in the OpenCode 2
//! server's own database. This scan looks for a byte marker, not a decoded tool result.
//!
//! OpenCode 2.2.3 keeps each message as JSON in `session_message.data`: an assistant row's
//! tool items sit in its `content`, and an item OpenCode keeps apart is a `session_part`
//! row of the message. An image a tool answered with is a file block whose `uri` is the
//! image's `data:` URL ([`crate::runner::store::media_backfill::DATA_URI`]). The database
//! is opened the way every host database is ([`crate::host_db`]): read-only, never
//! written, and never given an index of its own, so each page is read in OpenCode's own
//! order through its `(session_id, type, seq)` index.
use std::path::Path;

/// How many assistant rows one page reads. Each page is one short read of OpenCode's
/// database; a long session is scanned a page per sweep.
pub(crate) const PAGE_ROWS: i64 = 2_000;

/// The database of the OpenCode 2 server whose state folder is `server` (the folder a
/// session's content locator names).
pub(crate) use thalamus_harness_runner::agent_streams::sources::opencode2_database as database;

// Crate split compatibility: use the runner scan result when OpenCode 2 is a crate.
pub(crate) use crate::runner::store::media_backfill::Page;

pub(crate) async fn scan_page(
    session: String,
    server: String,
    after: Option<i64>,
) -> Result<Page, String> {
    let database = database(&server);
    tokio::task::spawn_blocking(move || scan(&database, &session, after, PAGE_ROWS))
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
}

/// The page of `session`'s assistant rows after `seq` `after` (from the first when
/// `None`), at most `rows` long.
pub(crate) fn scan(
    database: &Path,
    session: &str,
    after: Option<i64>,
    rows: i64,
) -> crate::host_db::Result<Page> {
    let reader = crate::host_db::open_readonly(database)?;
    let marker = crate::runner::store::media_backfill::DATA_URI;
    let read: Vec<(i64, String, bool)> = reader.read(|conn| {
        Ok(conn
            .prepare(
                "SELECT m.seq, m.id,
                        instr(m.data, ?4) > 0
                        OR EXISTS(SELECT 1 FROM session_part p
                                  WHERE p.session_id = m.session_id AND p.message_id = m.id
                                    AND instr(p.data, ?4) > 0)
                 FROM session_message m
                 WHERE m.session_id = ?1 AND m.type = 'assistant' AND m.seq > ?2
                 ORDER BY m.seq LIMIT ?3",
            )?
            .query_map(
                rusqlite::params![session, after.unwrap_or(i64::MIN), rows, marker],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?
            .collect::<rusqlite::Result<_>>()?)
    })?;
    Ok(Page {
        done: (read.len() as i64) < rows,
        through: read.last().map(|row| row.0),
        found: read
            .into_iter()
            .filter(|row| row.2)
            .map(|row| row.1)
            .collect(),
    })
}

#[cfg(test)]
/// The two OpenCode 2.2.3 tables the scan reads, with the indexes it reads them through,
/// as that version creates them: a stand-in database for tests.
pub(crate) const TEST_SCHEMA: &str = "
    CREATE TABLE `session_message` (`id` text PRIMARY KEY, `session_id` text NOT NULL,
        `type` text NOT NULL, `seq` integer NOT NULL, `time_created` integer NOT NULL,
        `time_updated` integer NOT NULL, `data` text NOT NULL);
    CREATE TABLE `session_part` (`message_id` text NOT NULL, `session_id` text NOT NULL,
        `ordinal` integer NOT NULL, `type` text NOT NULL, `call_id` text,
        `time_created` integer NOT NULL, `time_updated` integer NOT NULL,
        `data` text NOT NULL, CONSTRAINT `session_part_pk` PRIMARY KEY(`message_id`, `ordinal`));
    CREATE UNIQUE INDEX `session_message_session_seq_idx` ON `session_message` (`session_id`,`seq`);
    CREATE INDEX `session_message_session_type_seq_idx` ON `session_message` (`session_id`,`type`,`seq`);
    CREATE INDEX `session_part_session_message_idx` ON `session_part` (`session_id`,`message_id`,`ordinal`);";

/// A server's database with one chat in it, for tests.
#[cfg(test)]
pub(crate) struct TestChat {
    database: rusqlite::Connection,
    chat: String,
}

#[cfg(test)]
impl TestChat {
    pub(crate) fn new(server: &str, chat: &str) -> Self {
        let path = database(server);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let database = rusqlite::Connection::open(&path).unwrap();
        database.execute_batch(TEST_SCHEMA).unwrap();
        let chats = "CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL,
            parent_id TEXT, fork_session_id TEXT, fork_boundary TEXT, revert TEXT,
            version TEXT NOT NULL);";
        database.execute_batch(chats).unwrap();
        let row = "INSERT INTO session_v2(id,directory,version) VALUES(?1,'/place','2.7.0')";
        database.execute(row, [chat]).unwrap();
        let chat = chat.to_owned();
        Self { database, chat }
    }

    pub(crate) fn write(&self, id: &str, kind: &str, seq: i64, data: &str) {
        let row = rusqlite::params![id, self.chat, kind, seq, data];
        let insert = "INSERT INTO session_message VALUES(?1,?2,?3,?4,1,1,?5)";
        self.database.execute(insert, row).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image_row() -> String {
        serde_json::json!({"time": {"created": 1}, "content": [{"type": "tool", "id": "call_1",
            "name": "shot", "state": {"status": "completed", "input": {}, "content": [
                {"type": "file", "uri": "data:image/png;base64,YWJj", "mime": "image/png"}]}}]})
        .to_string()
    }

    /// How long the scan of one session of 160,000 messages takes, page by page, on a
    /// database in OpenCode 2.2.3's shape, open the way a running server keeps it (with
    /// its log and shared-memory files): every assistant row with a kilobyte of text and a
    /// tool result of 2 KB, and one in 500 with a 40 KB image. Prints the slowest page and
    /// the whole scan; a sweep runs one page per session.
    #[test]
    #[ignore = "measurement: run on Linux with --ignored --nocapture"]
    fn scan_cost_on_a_160000_message_session() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode.db");
        let mut db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        db.execute_batch(TEST_SCHEMA).unwrap();
        let text = "x".repeat(1024);
        let output = "y".repeat(2048);
        let image = format!("data:image/png;base64,{}", "A".repeat(40_000));
        let tx = db.transaction().unwrap();
        {
            let mut insert = tx
                .prepare("INSERT INTO session_message VALUES (?1,'ses_big',?2,?3,1,1,?4)")
                .unwrap();
            for seq in 0..160_000i64 {
                let assistant = seq % 2 == 1;
                let data = if assistant {
                    let mut result = vec![json!({"type": "text", "text": output})];
                    if seq % 1000 == 1 {
                        result.push(json!({"type": "file", "uri": image, "mime": "image/png"}));
                    }
                    json!({"time": {"created": seq}, "content": [
                        {"type": "text", "text": text},
                        {"type": "tool", "id": format!("call_{seq}"), "name": "bash",
                            "state": {"status": "completed", "input": {"command": "ls"}, "content": result}}]})
                } else {
                    json!({"time": {"created": seq}, "text": "a prompt"})
                };
                insert
                    .execute(rusqlite::params![
                        format!("msg_{seq:09}"),
                        if assistant { "assistant" } else { "user" },
                        seq,
                        data.to_string()
                    ])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
        let bytes = std::fs::metadata(&path).unwrap().len();
        let started = std::time::Instant::now();
        let (mut after, mut pages, mut found) = (None, 0, 0);
        let mut slowest = std::time::Duration::ZERO;
        loop {
            let page_started = std::time::Instant::now();
            let page = scan(&path, "ses_big", after, PAGE_ROWS).unwrap();
            slowest = slowest.max(page_started.elapsed());
            pages += 1;
            found += page.found.len();
            if page.done {
                break;
            }
            after = page.through;
        }
        println!(
            "OPENCODE2_MEDIA_SCAN messages=160000 database_bytes={bytes} pages={pages} found={found} slowest_page_ms={:.1} whole_scan_ms={:.1}",
            slowest.as_secs_f64() * 1000.0,
            started.elapsed().as_secs_f64() * 1000.0
        );
        assert_eq!(found, 160);
        drop(db);
    }

    /// The scan finds the inline-media marker in assistant message or part rows of
    /// the named session, one page at a time in `seq` order.
    #[test]
    fn a_scan_names_the_assistant_rows_holding_inline_tool_media_page_by_page() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(TEST_SCHEMA).unwrap();
        let text =
            serde_json::json!({"content": [{"type": "text", "text": "a data: URL"}]}).to_string();
        let message = |id: &str, session: &str, kind: &str, seq: i64, data: &str| {
            db.execute(
                "INSERT INTO session_message VALUES (?1,?2,?3,?4,1,1,?5)",
                rusqlite::params![id, session, kind, seq, data],
            )
            .unwrap();
        };
        message("msg_1", "ses_a", "assistant", 1, &image_row());
        message("msg_2", "ses_a", "assistant", 2, &text);
        // A user row's attached file was always media; the scan leaves user rows alone.
        message("msg_3", "ses_a", "user", 3, &image_row());
        message("msg_4", "ses_a", "assistant", 4, &text);
        db.execute(
            "INSERT INTO session_part VALUES ('msg_4','ses_a',0,'tool','call_2',1,1,?1)",
            [serde_json::json!({"type": "tool", "state": {"content": [
                {"type": "file", "uri": "data:image/png;base64,YWJj"}]}})
            .to_string()],
        )
        .unwrap();
        message("msg_5", "ses_b", "assistant", 5, &image_row());
        drop(db);
        let first = scan(&path, "ses_a", None, 2).unwrap();
        assert_eq!(
            first,
            Page {
                found: vec!["msg_1".into()],
                through: Some(2),
                done: false
            }
        );
        let second = scan(&path, "ses_a", first.through, 2).unwrap();
        assert_eq!(
            second,
            Page {
                found: vec!["msg_4".into()],
                through: Some(4),
                done: true
            }
        );
        assert_eq!(
            scan(&path, "ses_a", second.through, 2).unwrap(),
            Page {
                found: vec![],
                through: None,
                done: true
            }
        );
    }
}
