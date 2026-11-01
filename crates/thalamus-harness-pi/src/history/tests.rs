use super::*;
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::{BufWriter, Write};

fn header(version: u32) -> String {
    format!("{{\"type\":\"session\",\"version\":{version},\"id\":\"session\",\"timestamp\":\"2026-10-27T00:00:00Z\"}}\n")
}

fn message(id: &str, parent: Option<&str>, content: &str) -> String {
    format!(
        "{}\n",
        json!({"type":"message","id":id,"parentId":parent,
            "timestamp":"2026-10-27T00:00:00Z", "message":{"role":"user","content":content}})
    )
}

struct Fixture {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}
impl Fixture {
    fn new(body: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        fs::write(&path, format!("{}{body}", header(3))).unwrap();
        Self { _dir: dir, path }
    }
    fn reader(&self) -> HistoryReader {
        HistoryReader::open(&self.path, "session").unwrap()
    }
}

fn ids(page: &Page) -> Vec<&str> {
    page.entries
        .iter()
        .map(|entry| entry.cursor.entry_id.as_str())
        .collect()
}

#[test]
fn page_of_50_in_150000_entries_reads_bounded_bytes() {
    let f = Fixture::new("");
    let mut writer = BufWriter::new(OpenOptions::new().append(true).open(&f.path).unwrap());
    for index in 0..150_000 {
        let id = format!("entry-{index:06}");
        let parent = (index > 0).then(|| format!("entry-{:06}", index - 1));
        writer
            .write_all(message(&id, parent.as_deref(), "fixture text").as_bytes())
            .unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    assert!(fs::metadata(&f.path).unwrap().len() > 20_000_000);

    let mut reader = f.reader();
    let anchor = reader.cursor("entry-149999").unwrap().unwrap();
    let page = reader.page(&anchor, 50).unwrap();
    assert_eq!(page.entries.len(), 50);
    assert_eq!(ids(&page).first(), Some(&"entry-149949"));
    assert_eq!(ids(&page).last(), Some(&"entry-149998"));
    assert!(page.more);
    println!(
        "first page read {} bytes from 150000 entries",
        reader.bytes_read()
    );
    assert!(
        reader.bytes_read() <= 65_536,
        "history page read {} bytes; budget is 65536",
        reader.bytes_read()
    );

    // A fresh reader must resume at the saved offset, not rediscover the anchor
    // by scanning from either the start or the newest physical entry.
    let before: Cursor =
        serde_json::from_str(&serde_json::to_string(&page.entries[0].cursor).unwrap()).unwrap();
    let mut reader = f.reader();
    let page = reader.page(&before, 50).unwrap();
    assert_eq!(page.entries.len(), 50);
    assert_eq!(ids(&page).first(), Some(&"entry-149899"));
    assert_eq!(ids(&page).last(), Some(&"entry-149948"));
    println!("resumed page read {} bytes", reader.bytes_read());
    assert!(
        reader.bytes_read() <= 65_536,
        "resumed history page read {} bytes",
        reader.bytes_read()
    );
}

#[test]
fn torn_last_line_is_skipped_even_when_it_is_valid_json() {
    let committed = format!(
        "{}{}",
        message("root", None, "root"),
        message("window", Some("root"), "window")
    );
    for torn in [
        "{\"type\":\"message\",\"id\":",
        message("torn", Some("window"), "torn").trim_end(),
    ] {
        let f = Fixture::new(&format!("{committed}{torn}"));
        let mut reader = f.reader();
        assert!(reader.cursor("torn").unwrap().is_none());
        let anchor = reader.cursor("window").unwrap().unwrap();
        let page = reader.page(&anchor, 50).unwrap();
        assert_eq!(ids(&page), ["root"]);
        assert!(!page.more);
    }
}

#[test]
fn abandoned_branches_and_control_entries_are_skipped() {
    let f = Fixture::new(&format!(
        "{}{}{}{}{}{}{}",
        message("root", None, "root"),
        message("abandoned-1", Some("root"), "old branch"),
        message("abandoned-2", Some("abandoned-1"), "old branch"),
        "{\"type\":\"model_change\",\"id\":\"model\",\"parentId\":\"root\"}\n",
        message("active", Some("model"), "active branch"),
        message("window", Some("active"), "window"),
        message(
            "newer-abandoned",
            Some("abandoned-2"),
            "not the window's branch"
        ),
    ));
    let mut reader = f.reader();
    let anchor = reader.cursor("window").unwrap().unwrap();
    let page = reader.page(&anchor, 1).unwrap();
    assert_eq!(ids(&page), ["active"]);
    assert!(page.more);
    let page = reader.page(&page.entries[0].cursor, 1).unwrap();
    assert_eq!(ids(&page), ["root"]);
    assert!(!page.more);
    assert!(reader.message(&anchor, "abandoned-1").unwrap().is_none());
    assert!(reader
        .message(&anchor, "newer-abandoned")
        .unwrap()
        .is_none());
    assert!(reader.message(&anchor, "model").unwrap().is_none());
    assert_eq!(
        reader
            .message(&anchor, "active")
            .unwrap()
            .unwrap()
            .raw
            .get(),
        message("active", Some("model"), "active branch").trim_end()
    );
}

#[test]
fn migration_rewrite_expires_cursor_even_at_the_same_offset_and_id() {
    let body = format!(
        "{}{}",
        message("root", None, "root"),
        message("window", Some("root"), "window")
    );
    let f = Fixture::new(&body);
    let cursor = f.reader().cursor("window").unwrap().unwrap();
    println!("portable file identity: {:?}", cursor.identity);
    // Pi's migrations truncate/rewrite in place and change the header version.
    // A same-length header keeps the cursor entry id and offset unchanged.
    fs::write(&f.path, format!("{}{body}", header(4))).unwrap();
    let mut reader = f.reader();
    let replacement = reader.cursor("window").unwrap().unwrap();
    assert_eq!(replacement.offset, cursor.offset);
    assert_eq!(replacement.entry_id, cursor.entry_id);
    assert_ne!(replacement.identity, cursor.identity);
    let error = reader.page(&cursor, 50).unwrap_err();
    assert!(matches!(error, Error::CursorExpired));
    assert_eq!(error.to_string(), "cursor_expired");
    assert!(matches!(
        reader.message(&cursor, "root"),
        Err(Error::CursorExpired)
    ));
}

#[test]
fn append_preserves_cursor_and_history_reads_leave_file_bytes_unchanged() {
    let f = Fixture::new(&format!(
        "{}{}",
        message("root", None, "root"),
        message("window", Some("root"), "window")
    ));
    let cursor = f.reader().cursor("window").unwrap().unwrap();
    OpenOptions::new()
        .append(true)
        .open(&f.path)
        .unwrap()
        .write_all(message("new", Some("window"), "new").as_bytes())
        .unwrap();
    let original = fs::read(&f.path).unwrap();
    let mut reader = f.reader();
    assert_eq!(ids(&reader.page(&cursor, 50).unwrap()), ["root"]);
    assert_eq!(
        reader.message(&cursor, "window").unwrap().unwrap().cursor,
        cursor
    );
    assert_eq!(fs::read(&f.path).unwrap(), original);
}

#[test]
fn invalid_cursor_boundaries_ids_and_missing_parents_are_refused() {
    let f = Fixture::new(&format!(
        "{}{}",
        message("root", None, "root"),
        message("window", Some("root"), "window")
    ));
    let mut reader = f.reader();
    let cursor = reader.cursor("window").unwrap().unwrap();
    for offset in [0, cursor.offset + 1, u64::MAX] {
        let mut invalid = cursor.clone();
        invalid.offset = offset;
        assert!(matches!(
            reader.page(&invalid, 1),
            Err(Error::CursorExpired)
        ));
    }
    let mut invalid = cursor.clone();
    invalid.entry_id = "not-window".into();
    assert!(matches!(
        reader.page(&invalid, 1),
        Err(Error::CursorExpired)
    ));
    assert!(matches!(reader.page(&cursor, 0), Err(Error::InvalidLimit)));
    assert!(matches!(
        reader.page(&cursor, MAX_PAGE_ENTRIES + 1),
        Err(Error::InvalidLimit)
    ));

    let f = Fixture::new(&message("window", Some("missing"), "window"));
    let mut reader = f.reader();
    let cursor = reader.cursor("window").unwrap().unwrap();
    assert!(matches!(reader.page(&cursor, 1), Err(Error::CursorExpired)));
}

#[test]
fn large_crlf_entries_and_unicode_keep_raw_bytes() {
    let content = format!("{}\u{2028}\u{2029}é", "x".repeat(BLOCK_BYTES * 3));
    let raw = message("root", None, &content);
    let f = Fixture::new(
        &format!("{}{}", raw, message("window", Some("root"), "window")).replace('\n', "\r\n"),
    );
    let mut reader = f.reader();
    let anchor = reader.cursor("window").unwrap().unwrap();
    let page = reader.page(&anchor, 50).unwrap();
    assert_eq!(ids(&page), ["root"]);
    assert_eq!(page.entries[0].raw.get(), raw.trim_end());
    assert!(!page.more);
}

#[test]
fn foreign_headers_and_complete_corrupt_lines_are_refused() {
    let f = Fixture::new("not JSON\n");
    assert!(matches!(
        HistoryReader::open(&f.path, "other"),
        Err(Error::InvalidFile(_))
    ));
    assert!(matches!(
        f.reader().cursor("missing"),
        Err(Error::InvalidEntry)
    ));
}

/// Extension messages and branch summaries take ordinals, so a history page lists them
/// beside conversation messages; control entries stay out.
#[test]
fn custom_messages_and_branch_summaries_are_counted() {
    let f = Fixture::new(&format!(
        "{}{}{}{}{}",
        message("root", None, "root"),
        "{\"type\":\"custom_message\",\"id\":\"custom\",\"parentId\":\"root\",\"customType\":\"cortexkit:notice\",\"content\":\"hi\",\"display\":true}\n",
        "{\"type\":\"model_change\",\"id\":\"model\",\"parentId\":\"custom\"}\n",
        "{\"type\":\"branch_summary\",\"id\":\"branch\",\"parentId\":\"model\",\"fromId\":\"root\",\"summary\":\"s\"}\n",
        message("window", Some("branch"), "window"),
    ));
    let mut reader = f.reader();
    let anchor = reader.cursor("window").unwrap().unwrap();
    let page = reader.page(&anchor, 10).unwrap();
    assert_eq!(ids(&page), ["root", "custom", "branch"]);
    assert!(reader.message(&anchor, "branch").unwrap().is_some());
    assert!(reader.message(&anchor, "model").unwrap().is_none());
}

/// A session with no window pages from Pi's leaf, the journal's last entry, inclusive.
#[test]
fn a_page_through_the_leaf_includes_it() {
    let f = Fixture::new(&format!(
        "{}{}{}",
        message("root", None, "root"),
        message("middle", Some("root"), "middle"),
        message("leaf", Some("middle"), "leaf"),
    ));
    let mut reader = f.reader();
    let leaf = reader.leaf().unwrap().unwrap();
    assert_eq!(leaf.entry_id, "leaf");
    let page = reader.page_through(&leaf, 2).unwrap();
    assert_eq!(ids(&page), ["middle", "leaf"]);
    assert!(page.more);
    assert!(Fixture::new("").reader().leaf().unwrap().is_none());
}

/// A forward read returns the entries just after its anchor, oldest first, up to the
/// window's start, skipping abandoned branches; a gap past its bound is refused.
#[test]
fn forward_reads_return_the_entries_just_after_the_anchor() {
    let mut body = message("e0", None, "e0");
    for index in 1..10 {
        body.push_str(&message(
            &format!("e{index}"),
            Some(&format!("e{}", index - 1)),
            "x",
        ));
    }
    body.push_str(&message("abandoned", Some("e4"), "old branch"));
    let f = Fixture::new(&body);
    let mut reader = f.reader();
    let window = reader.cursor("e9").unwrap().unwrap();
    let e3 = reader.cursor("e3").unwrap().unwrap();
    let page = reader.after(&window, false, &e3, false, 2, 100).unwrap();
    assert_eq!(ids(&page), ["e4", "e5"]);
    assert!(page.more, "e6 to e8 remain before the window");
    let page = reader.after(&window, false, &e3, true, 2, 100).unwrap();
    assert_eq!(ids(&page), ["e3", "e4"]);
    let page = reader.after(&window, false, &e3, false, 10, 100).unwrap();
    assert_eq!(ids(&page), ["e4", "e5", "e6", "e7", "e8"]);
    assert!(!page.more);
    let page = reader.after(&window, true, &e3, false, 10, 100).unwrap();
    assert_eq!(ids(&page).last(), Some(&"e9"));
    assert!(matches!(
        reader.after(&window, false, &e3, false, 2, 3),
        Err(Error::TooFar)
    ));
    let abandoned = reader.cursor("abandoned").unwrap().unwrap();
    assert!(matches!(
        reader.after(&window, false, &abandoned, false, 2, 100),
        Err(Error::CursorExpired)
    ));
}
