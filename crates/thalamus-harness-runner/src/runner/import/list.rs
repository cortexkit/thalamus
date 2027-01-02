use super::app::{unavailable, Harness};
use crate::{
    runner::{Refusal, Runner},
    sqlite_integer::read_u64,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Serialize;
use serde_json::Value;
use std::cmp::Reverse;
use std::path::{Path, PathBuf};

#[path = "list_opencode1.rs"]
pub mod opencode1;
#[path = "list_opencode2.rs"]
pub mod opencode2;
#[path = "list_pi.rs"]
pub mod pi;

use opencode1::Origin;
pub use opencode2::classify_native as classify_opencode2;
pub(crate) use pi::classify as classify_pi;

impl Unsupported {
    pub fn own_refusal(self) -> Refusal {
        Refusal::new(
            "unsupported",
            "the chat can't be read",
            Some(serde_json::json!(self)),
        )
    }
}

pub fn own_pi_file(
    location: &Path,
    id: &str,
    read_header: impl Fn(&Path) -> Option<Value>,
) -> Result<Option<PathBuf>, Refusal> {
    let read = std::fs::read_dir(location)
        .map_err(|_| Unsupported::whole_session(Code::Unreadable).own_refusal())?;
    pi::install_candidate(read, id, |path| Ok(read_header(path)))
        .map_err(|_| Unsupported::whole_session(Code::Unreadable).own_refusal())?
        .transpose()
        .map_err(Unsupported::own_refusal)
}

pub fn check_own_pi(path: &Path, id: &str, version: Option<u64>, size: u64) -> Result<(), Refusal> {
    match classify_pi(path, id, version, size) {
        Ok(check) => check
            .unsupported
            .map_or(Ok(()), |reason| Err(reason.own_refusal())),
        Err(_) => Err(Unsupported::whole_session(Code::Unreadable).own_refusal()),
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Ok,
    None,
    Unreadable,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Subagent {
    No,
    Maybe,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Code {
    UnprovenVersion,
    UnknownEntry,
    InvalidJournal,
    DuplicateSession,
    #[serde(rename = "opencode_media_blob")]
    OpenCodeMediaBlob,
    Unreadable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Unsupported {
    pub(crate) code: Code,
    pub(crate) entry: Option<String>,
}

impl Unsupported {
    fn whole_session(code: Code) -> Self {
        Self { code, entry: None }
    }
}

#[derive(Clone, Default)]
pub(crate) struct JournalCheck {
    pub(crate) unsupported: Option<Unsupported>,
    message_count: u64,
    title: Option<String>,
}

#[derive(Serialize)]
struct Installed {
    session_ref: String,
    at_ms: u64,
}

#[derive(Serialize)]
struct Session {
    session: String,
    title: String,
    folder: String,
    created_at_ms: u64,
    updated_at_ms: u64,
    message_count: u64,
    subagent: Subagent,
    writer_version: Option<String>,
    supported: bool,
    unsupported: Option<Unsupported>,
    installed: Option<Installed>,
    /// Said only of a chat that OpenCode 2 has converted and that went on in OpenCode 1
    /// afterwards: it is listed and imported as OpenCode 1 has it. Magic Context refuses such
    /// a chat unless the row says so.
    #[serde(rename = "read_from", skip_serializing_if = "Origin::is_unsaid")]
    origin: Origin,
}

impl Session {
    fn key(&self) -> (Reverse<u64>, &str) {
        (Reverse(self.updated_at_ms), &self.session)
    }

    fn refuse(&mut self, unsupported: Unsupported) {
        self.supported = false;
        self.unsupported = Some(unsupported);
    }
}

#[derive(Serialize)]
struct Source {
    state: State,
    location: String,
    skipped: usize,
}

#[derive(Serialize)]
pub struct Page {
    source: Source,
    sessions: Vec<Session>,
    next: Option<String>,
}

impl Page {
    fn empty(location: &Path, state: State) -> Self {
        Self {
            source: Source {
                state,
                location: location.to_string_lossy().into_owned(),
                skipped: 0,
            },
            sessions: Vec::new(),
            next: None,
        }
    }

    fn new(location: &Path, skipped: usize, sessions: Vec<Session>, has_more: bool) -> Self {
        let next = sessions.last().filter(|_| has_more).map(|row| {
            // This pair has no values JSON cannot encode.
            URL_SAFE_NO_PAD.encode(serde_json::json!([row.updated_at_ms, row.session]).to_string())
        });
        Self {
            source: Source {
                state: State::Ok,
                location: location.to_string_lossy().into_owned(),
                skipped,
            },
            sessions,
            next,
        }
    }

    fn attach_installed(
        &mut self,
        conn: &rusqlite::Connection,
        harness: &str,
    ) -> rusqlite::Result<()> {
        use rusqlite::OptionalExtension;

        let mut query = conn.prepare_cached(&format!(
            "SELECT i.session_ref_new, i.installed_at_ms FROM thalamus_import_installed i
             LEFT JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
             LEFT JOIN thalamus_import_pending_release d USING (session_ref_new)
             WHERE i.harness=?1 AND i.session=?2 AND NOT {}",
            super::store::DELETED
        ))?;
        for row in &mut self.sessions {
            row.installed = query
                .query_row((harness, &row.session), |row| {
                    Ok(Installed {
                        session_ref: row.get(0)?,
                        at_ms: read_u64(row, 1)?,
                    })
                })
                .optional()?;
        }
        Ok(())
    }
}

type Cursor<'a> = Option<(u64, &'a str)>;

/// The title the import listing shows for a chat, from its stored title or, when that
/// cleans to nothing, its first user message: one leading `<!-- … -->` comment removed
/// (OpenCode 2 chats migrated from OpenCode 1 keep their whole first prompt as the title,
/// behind such a comment), the first non-empty line trimmed, and at most 80 characters,
/// ending in `…` when cut. `None` when nothing is left.
fn clean_title(text: &str) -> Option<String> {
    const LIMIT: usize = 80;

    let text = text.trim_start();
    let text = text
        .strip_prefix("<!--")
        .and_then(|comment| comment.split_once("-->"))
        .map_or(text, |(_, rest)| rest);
    let line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    let mut chars = line.char_indices();
    if let Some((end, _)) = chars.nth(LIMIT - 1).filter(|_| chars.next().is_some()) {
        let mut title = line[..end].to_owned();
        title.push('…');
        Some(title)
    } else {
        Some(line.to_owned())
    }
}

fn text_content(content: &Value) -> Option<String> {
    if let Some(text) = content.as_str() {
        return Some(text.to_owned());
    }
    let parts: Vec<_> = content
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}

fn decode_session_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        session: row.get(0)?,
        title: row
            .get::<_, Option<String>>(1)?
            .as_deref()
            .and_then(clean_title)
            .unwrap_or_default(),
        folder: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
        created_at_ms: read_u64(row, 3)?,
        updated_at_ms: read_u64(row, 4)?,
        writer_version: row.get(5)?,
        message_count: read_u64(row, 6)?,
        subagent: Subagent::No,
        supported: true,
        unsupported: None,
        installed: None,
        origin: Origin::default(),
    })
}

pub(super) async fn serve(
    runner: &Runner,
    harness: Harness,
    after: Option<(u64, String)>,
    limit: u16,
) -> Result<Value, Refusal> {
    let started = std::time::Instant::now();
    let location = match harness {
        Harness::Opencode2 => opencode2::location(),
        Harness::Pi => pi::location(),
    }
    .ok_or_else(unavailable)?;
    let own_root = runner.harness_move_root.get().cloned();
    let hosts = runner.move_hosts.clone();
    let mut page = tokio::task::spawn_blocking(move || {
        let after = after.as_ref().map(|(time, id)| (*time, id.as_str()));
        match harness {
            Harness::Opencode2 => opencode2::list(&location, own_root.as_deref(), after, limit),
            Harness::Pi => pi::list(hosts.as_ref(), &location, after, usize::from(limit)),
        }
    })
    .await
    .map_err(|_| unavailable())?;

    // The host file and its read transaction are closed before touching the module store.
    let name = match harness {
        Harness::Opencode2 => "opencode2",
        Harness::Pi => "pi",
    };
    if !page.sessions.is_empty() {
        runner
            .store
            .read("", |tx| page.attach_installed(tx.tx, name))
            .map_err(|_| unavailable())?;
    }
    // A page reports what it found without any chat's title or text, so an importer that
    // shows nothing can be told apart from a source with nothing to import.
    let refused = page.sessions.iter().filter(|row| !row.supported).count();
    let installed = page
        .sessions
        .iter()
        .filter(|row| row.installed.is_some())
        .count();
    tracing::info!(target: "runner", harness = name, state = ?page.source.state,
        rows = page.sessions.len(), refused, installed, skipped = page.source.skipped,
        more = page.next.is_some(), elapsed_ms = started.elapsed().as_millis() as u64,
        "import listing page served");
    serde_json::to_value(page).map_err(|_| unavailable())
}

fn source_root(var: &str, fallback: &Path) -> Option<PathBuf> {
    let root = match std::env::var_os(var).filter(|root| !root.is_empty()) {
        Some(root) => PathBuf::from(root),
        None => std::env::home_dir()?.join(fallback),
    };
    std::path::absolute(root).ok()
}

#[test]
fn import_list_cleans_the_first_nonempty_title_line() {
    for (input, expected) in [
        (
            " \n<!-- migrated from OpenCode session ses_old at yesterday -->\n\n  Build a demo  \nMore details",
            Some("Build a demo"),
        ),
        ("# Heading\nParagraph", Some("# Heading")),
        ("**Bold**\nParagraph", Some("**Bold**")),
        ("Title <!-- keep me -->", Some("Title <!-- keep me -->")),
        ("<!-- strip me --> <!-- keep me -->", Some("<!-- keep me -->")),
        ("<!-- unfinished comment", Some("<!-- unfinished comment")),
        ("\n \t\r\n", None),
        ("<!-- comment only -->\n ", None),
    ] {
        assert_eq!(clean_title(input).as_deref(), expected, "{input:?}");
    }
}

#[test]
fn import_list_caps_titles_at_80_unicode_scalars() {
    let exact = "é".repeat(80);
    assert_eq!(clean_title(&exact), Some(exact.clone()));
    assert_eq!(
        clean_title(&"a".repeat(81)),
        Some(format!("{}…", "a".repeat(79)))
    );
    assert_eq!(
        clean_title(&format!("{exact}界")),
        Some(format!("{}…", "é".repeat(79)))
    );
}

#[test]
fn import_list_session_row_preserves_columns_and_rejects_negative_counts_and_times() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let mut query = conn
        .prepare("SELECT 'ses_a', '<!-- imported -->  Title', NULL, ?1, ?2, '2.6.1', ?3")
        .unwrap();
    let values = [11_i64, 22, 3];
    let row = query.query_row(values, decode_session_row).unwrap();
    assert_eq!(
        serde_json::to_value(row).unwrap(),
        serde_json::json!({
            "session": "ses_a", "title": "Title", "folder": "", "created_at_ms": 11,
            "updated_at_ms": 22, "message_count": 3, "subagent": "no", "writer_version": "2.6.1",
            "supported": true, "unsupported": null, "installed": null,
        })
    );
    for (parameter, column) in [3, 4, 6].into_iter().enumerate() {
        let mut invalid = values;
        invalid[parameter] = -1;
        assert!(matches!(
            query.query_row(invalid, decode_session_row),
            Err(rusqlite::Error::IntegralValueOutOfRange(index, -1)) if index == column
        ));
    }
}

#[test]
fn import_list_installed_uses_the_harness_and_native_id() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(super::store::MIGRATIONS[0].statements)
        .unwrap();
    conn.execute_batch(super::store::DELETION_MIGRATIONS[0].statements)
        .unwrap();
    conn.execute_batch(
        "CREATE TABLE harness_runner_session (session_ref TEXT PRIMARY KEY, record TEXT);
         INSERT INTO thalamus_import_installed
            (session_ref_new, harness, session, native_session, folder, list_id,
             list_path, entries_path, bytes, sha256, tag_floor, installed_at_ms)
         VALUES ('new_ref','pi','native','native','/work','imp_x','/list','/entries',4,'sha',0,1234),
                ('other_ref','opencode2','native','native','/work','imp_y','/list2','/entries2',4,'sha',0,5678);",
    ).unwrap();
    let row = |session: &str| Session {
        session: session.to_owned(),
        title: String::new(),
        folder: "/work".into(),
        created_at_ms: 0,
        updated_at_ms: 0,
        message_count: 0,
        subagent: Subagent::No,
        writer_version: None,
        supported: true,
        unsupported: None,
        installed: None,
        origin: Origin::default(),
    };
    let mut page = Page::new(
        Path::new("/source"),
        0,
        vec![row("native"), row("missing")],
        false,
    );
    page.attach_installed(&conn, "pi").unwrap();
    let result = serde_json::to_value(&page).unwrap();
    assert_eq!(
        result["sessions"][0]["installed"],
        serde_json::json!({"session_ref":"new_ref","at_ms":1234})
    );
    assert_eq!(result["sessions"][1]["installed"], Value::Null);

    conn.execute_batch(
        "INSERT INTO harness_runner_session VALUES ('new_ref','{\"expired_at\":456}');
         INSERT INTO thalamus_import_pending_release VALUES ('other_ref',567);",
    )
    .unwrap();
    for harness in ["pi", "opencode2"] {
        page.attach_installed(&conn, harness).unwrap();
        assert_eq!(
            serde_json::to_value(&page).unwrap()["sessions"][0]["installed"],
            Value::Null
        );
    }
}
