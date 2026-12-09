use super::app::{unavailable, Harness};
use crate::runner::{Refusal, Runner};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Serialize;
use serde_json::Value;
use std::cmp::Reverse;
use std::path::{Path, PathBuf};

#[path = "list_opencode2.rs"]
pub(super) mod opencode2;
#[path = "list_pi.rs"]
pub(super) mod pi;

pub(crate) use opencode2::classify as classify_opencode2;
pub(crate) use pi::classify as classify_pi;

#[derive(Serialize)]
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

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Code {
    UnprovenVersion,
    UnknownEntry,
    InvalidJournal,
    DuplicateSession,
    Unreadable,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Unsupported {
    pub(crate) code: Code,
    pub(crate) entry: Option<String>,
}

impl Unsupported {
    fn whole_session(code: Code) -> Self {
        Self { code, entry: None }
    }
}

#[derive(Default)]
pub(crate) struct JournalCheck {
    pub(crate) unsupported: Option<Unsupported>,
    message_count: u64,
    name: Option<String>,
    first_user: Option<String>,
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
struct Page {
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

        let mut query = conn.prepare_cached(
            "SELECT session_ref_new, installed_at_ms FROM thalamus_import_installed
             WHERE harness = ?1 AND session = ?2",
        )?;
        for row in &mut self.sessions {
            row.installed = query
                .query_row((harness, &row.session), |row| {
                    Ok(Installed {
                        session_ref: row.get(0)?,
                        at_ms: nonnegative_integer(row, 1)?,
                    })
                })
                .optional()?;
        }
        Ok(())
    }
}

type Cursor<'a> = Option<(u64, &'a str)>;

fn nonnegative_integer(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

pub(super) async fn serve(
    runner: &Runner,
    harness: Harness,
    after: Option<(u64, String)>,
    limit: u16,
) -> Result<Value, Refusal> {
    let location = match harness {
        Harness::Opencode2 => opencode2::location(),
        Harness::Pi => pi::location(),
    }
    .ok_or_else(unavailable)?;
    let own_root = runner.harness_move_root.get().cloned();
    let mut page = tokio::task::spawn_blocking(move || {
        let after = after.as_ref().map(|(time, id)| (*time, id.as_str()));
        match harness {
            Harness::Opencode2 => opencode2::list(&location, own_root.as_deref(), after, limit),
            Harness::Pi => pi::list(&location, after, usize::from(limit)),
        }
    })
    .await
    .map_err(|_| unavailable())?;

    // The host file and its read transaction are closed before touching the module store.
    if !page.sessions.is_empty() {
        let harness = match harness {
            Harness::Opencode2 => "opencode2",
            Harness::Pi => "pi",
        };
        runner
            .store
            .read("", |tx| page.attach_installed(tx.tx, harness))
            .map_err(|_| unavailable())?;
    }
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
fn import_list_installed_uses_the_harness_and_native_id() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(super::store::MIGRATIONS[0].statements)
        .unwrap();
    conn.execute_batch(
        "INSERT INTO thalamus_import_installed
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
    };
    let mut page = Page::new(
        Path::new("/source"),
        0,
        vec![row("native"), row("missing")],
        false,
    );
    page.attach_installed(&conn, "pi").unwrap();
    let result = serde_json::to_value(page).unwrap();
    assert_eq!(
        result["sessions"][0]["installed"],
        serde_json::json!({"session_ref":"new_ref","at_ms":1234})
    );
    assert_eq!(result["sessions"][1]["installed"], Value::Null);
}
