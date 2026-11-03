//! Offline export for a session moved in from standalone Magic Context (llm-runner
//! §9.6, `message_checkpoint`).
//!
//! `export-moved-session certificate` reads a stopped copy of the session's OpenCode
//! database and writes the move's certificate: how many counted messages (§4.8) come
//! before the adoption cut, and the last of them, which the move folds. Magic Context's
//! move writes the certificate into the marker key and the Setup checkpoint, so the
//! runner's lineage starts at that count and `session.head.cut` names that message.
//!
//! `export-moved-session messages` writes the list Magic Context's move-in renumbers
//! its stored summaries by: every message row of the session in OpenCode's order, each
//! with the compaction contract's entry ordinal and whether the standalone plugin
//! counted it as a finished summary.
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use rusqlite::params;
use serde_json::{json, Map, Value};

use crate::Error;

pub mod pi;

pub const SUBCOMMAND: &str = "export-moved-session";

/// The certificate: `{session, cut, message_count, head_cut: {mid, digest, written_at}}`.
#[derive(Debug, PartialEq)]
pub struct Certificate {
    pub session: String,
    pub cut: String,
    pub message_count: u64,
    pub head_cut: cortexkit_role_llm_runner::read::HeadCut,
}

impl Certificate {
    pub fn to_json(&self) -> Value {
        json!({
            "session": self.session,
            "cut": self.cut,
            "message_count": self.message_count,
            "head_cut": self.head_cut,
        })
    }
}

#[derive(Debug, PartialEq)]
struct Args {
    db: PathBuf,
    session: String,
    cut: String,
    out: PathBuf,
}

/// The `--name value` pairs after a step's name, each of `allowed` exactly once.
/// Anything missing, repeated or unknown is refused before a file is opened.
fn flags(
    args: impl IntoIterator<Item = OsString>,
    allowed: &[&'static str],
) -> Result<BTreeMap<&'static str, OsString>, Error> {
    let mut args = args.into_iter();
    let mut values = BTreeMap::new();
    while let Some(flag) = args.next() {
        let name = flag
            .to_str()
            .and_then(|flag| flag.strip_prefix("--"))
            .and_then(|flag| allowed.iter().find(|name| **name == flag))
            .ok_or_else(|| format!("unknown argument {flag:?}"))?;
        let value = args
            .next()
            .ok_or_else(|| format!("{flag:?} needs a value"))?;
        if values.insert(*name, value).is_some() {
            return Err(format!("{flag:?} given twice").into());
        }
    }
    if let Some(missing) = allowed.iter().find(|name| !values.contains_key(*name)) {
        return Err(format!("--{missing} is required").into());
    }
    Ok(values)
}

fn text(values: &mut BTreeMap<&'static str, OsString>, name: &str) -> Result<String, Error> {
    values
        .remove(name)
        .ok_or_else(|| format!("--{name} is required"))?
        .into_string()
        .map_err(|_| format!("--{name} is not UTF-8").into())
}

/// Parse `certificate --db <path> --session <ses_…> --cut <mid> --out <dir>`.
fn parse(args: Vec<OsString>) -> Result<Args, Error> {
    let mut args = args.into_iter();
    if args.next().as_deref() != Some("certificate".as_ref()) {
        return Err(format!("usage: ck-thalamus-harness {SUBCOMMAND} certificate --db <opencode.db> --session <id> --cut <mid> --out <dir>").into());
    }
    let mut values = flags(args, &["db", "session", "cut", "out"])?;
    Ok(Args {
        db: values.remove("db").expect("required").into(),
        session: text(&mut values, "session")?,
        cut: text(&mut values, "cut")?,
        out: values.remove("out").expect("required").into(),
    })
}

/// The `messages` step's name.
pub const MESSAGES_STEP: &str = "messages";

/// Parse `--db <path> --session <ses_…> --out <dir>`, after the step's name.
fn parse_messages(
    args: impl IntoIterator<Item = OsString>,
) -> Result<(PathBuf, String, PathBuf), Error> {
    let mut values = flags(args, &["db", "session", "out"])?;
    Ok((
        values.remove("db").expect("required").into(),
        text(&mut values, "session")?,
        values.remove("out").expect("required").into(),
    ))
}

/// Run the subcommand: 0 on success, 2 on a refusal (printed on stderr, nothing written).
pub fn run(args: Vec<OsString>) -> i32 {
    let outcome = if args.first().is_some_and(|step| step == MESSAGES_STEP) {
        parse_messages(args.into_iter().skip(1)).and_then(|(db, session, out)| {
            let list = move_in_messages(&db, &session)?;
            write_new(&out.join("messages.json"), &list)?;
            Ok(json!({"session": session, "messages": list["messages"].as_array().map_or(0, Vec::len), "newest": list["newest"]}))
        })
    } else if args.first().is_some_and(|step| step == pi::STEP) {
        pi::parse(args.into_iter().skip(1)).and_then(|args| {
            let certificate = pi::certificate(&args.journal, &args.session, &args.cut)?;
            write_new(&args.out.join("certificate.json"), &certificate)?;
            Ok(certificate)
        })
    } else {
        parse(args).and_then(|args| {
            let certificate = certificate(&args.db, &args.session, &args.cut)?;
            write_new(&args.out.join("certificate.json"), &certificate.to_json())?;
            Ok(certificate.to_json())
        })
    };
    match outcome {
        Ok(summary) => {
            println!("{summary}");
            0
        }
        Err(error) => {
            eprintln!("REFUSED: {error}");
            2
        }
    }
}

/// The certificate for moving `session` with its adoption cut at `cut`, read from a
/// stopped copy of its OpenCode database.
pub fn certificate(db: &Path, session: &str, cut: &str) -> Result<Certificate, Error> {
    let reader = crate::opencode_rows::readonly_database(db)?;
    let messages = reader.read(|conn| session_messages(conn, session))?;
    let at = cut_position(&messages, cut)?;
    require_finished(&messages, at)?;
    let mut count = 0u64;
    let mut last = None;
    let counted = crate::compaction::opencode::counted_rows(&messages);
    for (message, _) in messages[..at].iter().zip(&counted).filter(|(_, c)| **c) {
        count = count.checked_add(1).ok_or("message count overflow")?;
        last = Some(message);
    }
    let folded = last.ok_or("no counted message precedes the cut")?;
    // The certified message's digest must not change after the move, so it must be
    // settled too.
    if unfinished(folded) {
        return Err(format!("message {} is unfinished", folded["info"]["id"]).into());
    }
    let mid = folded["info"]["id"]
        .as_str()
        .ok_or("the folded message has no id")?
        .to_owned();
    let written_at = folded["info"]["time"]["created"]
        .as_u64()
        .ok_or("the folded message has no creation time")?;
    // The §4.2 stored-content digest, as `session.read` reports it for a message the
    // runner never rendered with tags.
    let (described, _, _) = crate::runner::media::describe(folded, false)?;
    Ok(Certificate {
        session: session.to_owned(),
        cut: cut.to_owned(),
        message_count: count,
        head_cut: cortexkit_role_llm_runner::read::HeadCut::new(mid, described.digest, written_at),
    })
}

/// The list Magic Context's move-in renumbers its stored summaries by, read from a
/// stopped copy of the session's OpenCode database: `{session, messages, newest}`.
///
/// - `messages` holds every message row in OpenCode's order `(time_created, id)`, each
///   `{mid, entry, finished_summary}`.
/// - `entry` is the row's ordinal under the runner's OpenCode 1 counting
///   ([`crate::compaction::opencode::counted_rows`]), counted from 1, and null for both
///   rows of a completed compaction pair.
/// - `finished_summary` is a different rule on purpose: the standalone Magic Context
///   plugin's, exactly `summary: true` and `finish: "stop"`, with or without an error.
///   Move-in rebuilds that plugin's old numbering from it.
/// - `newest` is the last entry, `{mid, ordinal}`.
///
/// A session whose newest message is still being written is refused, since the list
/// must not change after it is taken.
pub fn move_in_messages(db: &Path, session: &str) -> Result<Value, Error> {
    let reader = crate::opencode_rows::readonly_database(db)?;
    let messages = reader.read(|conn| session_messages(conn, session))?;
    let last = messages.last().ok_or("the session has no messages")?;
    if unfinished(last) {
        return Err(format!("message {} is unfinished", last["info"]["id"]).into());
    }
    let counted = crate::compaction::opencode::counted_rows(&messages);
    let mut ordinal = 0u64;
    let mut newest = None;
    let mut rows = Vec::with_capacity(messages.len());
    for (message, counted) in messages.iter().zip(counted) {
        let info = &message["info"];
        let mid = info["id"].as_str().ok_or("a message has no id")?;
        let entry = if counted {
            ordinal += 1;
            newest = Some(json!({"mid": mid, "ordinal": ordinal}));
            Some(ordinal)
        } else {
            None
        };
        let finished_summary = info["summary"] == true && info["finish"] == "stop";
        rows.push(json!({"mid": mid, "entry": entry, "finished_summary": finished_summary}));
    }
    Ok(json!({
        "session": session,
        "messages": rows,
        "newest": newest.ok_or("the session has no entries")?,
    }))
}

/// Every message of `session` in OpenCode's order `(time_created, id)`, as OpenCode's
/// own reader builds them (`message-v2.ts`): `info` is the row's data with `id` and
/// `sessionID`, and each part's data gains `id`, `sessionID` and `messageID`, parts in
/// id order. Unfinished messages are included; [`require_finished`] checks the ones a
/// move depends on.
pub(crate) fn session_messages(
    conn: &rusqlite::Connection,
    session: &str,
) -> crate::opencode_rows::Result<Vec<Value>> {
    let mut statement =
        conn.prepare("SELECT id, data FROM message WHERE session_id=?1 ORDER BY time_created, id")?;
    let mut rows = statement.query(params![session])?;
    let mut parts = conn
        .prepare("SELECT id, data FROM part WHERE message_id=?1 AND session_id=?2 ORDER BY id")?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let data: String = row.get(1)?;
        let mut info: Map<String, Value> =
            serde_json::from_str(&data).map_err(|_| format!("message {id} is not JSON"))?;
        info.insert("id".into(), json!(id));
        info.insert("sessionID".into(), json!(session));
        let mut message_parts = Vec::new();
        let mut part_rows = parts.query(params![id, session])?;
        while let Some(part) = part_rows.next()? {
            let part_id: String = part.get(0)?;
            let data: String = part.get(1)?;
            let mut value: Map<String, Value> =
                serde_json::from_str(&data).map_err(|_| format!("part {part_id} is not JSON"))?;
            value.insert("id".into(), json!(part_id));
            value.insert("sessionID".into(), json!(session));
            value.insert("messageID".into(), json!(id));
            message_parts.push(Value::Object(value));
        }
        messages.push(json!({"info": info, "parts": message_parts}));
    }
    Ok(messages)
}

/// An assistant message OpenCode never completed and never marked with an error, that
/// has parts. One with no parts is a step whose loop died before the model call: it
/// never changes again, OpenCode never shows it to the model, and the runner doesn't
/// count it.
fn unfinished(message: &Value) -> bool {
    let info = &message["info"];
    info["role"] == "assistant"
        && !info["time"]["completed"].is_number()
        && !info["error"].is_object()
        && message["parts"]
            .as_array()
            .is_some_and(|parts| !parts.is_empty())
}

/// Refuses when a message at or after `from` is unfinished. Those are the messages
/// the runner holds after the move, and a turn still being written must not be
/// copied. Older history only contributes to `message_count`, which counts a message
/// the same way whether or not it finished. So an interrupted turn left behind long
/// before the cut, which can never finish, doesn't block the move.
pub(crate) fn require_finished(messages: &[Value], from: usize) -> Result<(), Error> {
    match messages[from..].iter().find(|message| unfinished(message)) {
        Some(message) => Err(format!("message {} is unfinished", message["info"]["id"]).into()),
        None => Ok(()),
    }
}

/// The position of `cut` in `messages`, or a refusal naming it.
pub(crate) fn cut_position(messages: &[Value], cut: &str) -> Result<usize, Error> {
    messages
        .iter()
        .position(|message| message["info"]["id"] == cut)
        .ok_or_else(|| "the cut message is not in the session".into())
}

/// Write `value` to `path`, never over an existing file, through a temporary file
/// renamed into place without overwriting.
fn write_new(path: &Path, value: &Value) -> Result<(), Error> {
    write_new_bytes(path, &serde_json::to_vec_pretty(value)?)
}

fn write_new_bytes(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if path.exists() {
        return Err(format!("{} already exists", path.display()).into());
    }
    let staged = path.with_extension("partial");
    std::fs::write(&staged, bytes)?;
    std::fs::File::open(&staged)?.sync_all()?;
    let placed = std::fs::hard_link(&staged, path);
    let _ = std::fs::remove_file(&staged);
    placed.map_err(|error| format!("{}: {error}", path.display()).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database(dir: &Path) -> PathBuf {
        let path = dir.join("opencode.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
        )
        .unwrap();
        let message = |id: &str, at: i64, data: Value, parts: &[Value]| {
            conn.execute(
                "INSERT INTO message VALUES (?1,'ses_a',?2,?2,?3)",
                params![id, at, data.to_string()],
            )
            .unwrap();
            for (index, part) in parts.iter().enumerate() {
                conn.execute(
                    "INSERT INTO part VALUES (?1,?2,'ses_a',?3,?3,?4)",
                    params![format!("prt_{id}_{index}"), id, at, part.to_string()],
                )
                .unwrap();
            }
        };
        let text = |text: &str| json!({"type":"text","text":text});
        message(
            "m1",
            1,
            json!({"role":"user","time":{"created":1}}),
            &[text("one")],
        );
        message(
            "m2",
            2,
            json!({"role":"assistant","time":{"created":2,"completed":3}}),
            &[text("two")],
        );
        // A native cut's marker and its finished summary, which answers it, are not
        // counted (compaction contract W4.2).
        message(
            "m3",
            4,
            json!({"role":"user","time":{"created":4}}),
            &[json!({"type":"compaction","auto":true})],
        );
        message(
            "m4",
            5,
            json!({"role":"assistant","summary":true,"finish":"stop","parentID":"m3","time":{"created":5,"completed":6}}),
            &[text("summary")],
        );
        message(
            "m5",
            7,
            json!({"role":"user","time":{"created":7}}),
            &[text("five")],
        );
        // The standalone marker that becomes the adoption cut counts, and so does
        // what follows it.
        message(
            "m6",
            8,
            json!({"role":"user","time":{"created":8}}),
            &[
                text("standalone summary"),
                json!({"type":"compaction","auto":false}),
            ],
        );
        message(
            "m7",
            9,
            json!({"role":"assistant","time":{"created":9,"completed":10}}),
            &[text("seven")],
        );
        path
    }

    #[test]
    fn the_certificate_counts_messages_before_the_cut_and_names_the_last() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path());
        let certificate = certificate(&db, "ses_a", "m6").unwrap();
        assert_eq!(certificate.message_count, 3, "m1, m2 and m5 count");
        assert_eq!(certificate.head_cut.mid, "m5");
        assert_eq!(certificate.head_cut.written_at, 7);
        // The digest is the one session.read reports for that message as OpenCode
        // builds it.
        let m5 = json!({"info":{"role":"user","time":{"created":7},"id":"m5","sessionID":"ses_a"},
            "parts":[{"type":"text","text":"five","id":"prt_m5_0","sessionID":"ses_a","messageID":"m5"}]});
        let (described, _, _) = crate::runner::media::describe(&m5, false).unwrap();
        assert_eq!(certificate.head_cut.digest, described.digest);
    }

    #[test]
    fn a_cut_outside_the_session_or_with_nothing_before_it_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path());
        assert!(certificate(&db, "ses_a", "missing").is_err());
        assert!(certificate(&db, "ses_a", "m1").is_err());
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO message VALUES ('m8','ses_a',11,11,'{\"role\":\"assistant\",\"time\":{\"created\":11}}')",
            [],
        )
        .unwrap();
        // With no parts it's a dead step, which never changes and doesn't block.
        drop(conn);
        assert!(certificate(&db, "ses_a", "m6").is_ok());
        // A turn still being written has parts.
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO part VALUES ('prt_m8_0','m8','ses_a',11,11,'{\"type\":\"text\",\"text\":\"partial\"}')",
            [],
        )
        .unwrap();
        drop(conn);
        let error = certificate(&db, "ses_a", "m6").unwrap_err().to_string();
        assert!(error.contains("unfinished"), "{error}");
    }

    /// An interrupted turn long before the cut never finishes. It counts like any
    /// message and doesn't block the move; only what the runner will hold must be
    /// settled.
    #[test]
    fn an_unfinished_message_below_the_cut_counts_and_does_not_block_the_move() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path());
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO message VALUES ('m2b','ses_a',3,3,'{\"role\":\"assistant\",\"time\":{\"created\":3}}')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO part VALUES ('prt_m2b_0','m2b','ses_a',3,3,'{\"type\":\"text\",\"text\":\"interrupted\"}')",
            [],
        )
        .unwrap();
        drop(conn);
        let certificate = certificate(&db, "ses_a", "m6").unwrap();
        assert_eq!(certificate.message_count, 4, "m1, m2, m2b and m5 count");
        assert_eq!(certificate.head_cut.mid, "m5");
    }

    #[test]
    fn arguments_are_all_required_and_unknown_ones_refused() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        let full = args(&[
            "certificate",
            "--db",
            "a.db",
            "--session",
            "s",
            "--cut",
            "c",
            "--out",
            "o",
        ]);
        assert_eq!(
            parse(full).unwrap(),
            Args {
                db: "a.db".into(),
                session: "s".into(),
                cut: "c".into(),
                out: "o".into()
            }
        );
        assert!(parse(args(&[
            "certificate",
            "--db",
            "a.db",
            "--session",
            "s",
            "--cut",
            "c"
        ]))
        .is_err());
        assert!(parse(args(&["certificate", "--db", "a.db", "--bad", "x"])).is_err());
        assert!(parse(args(&["pages"])).is_err());
    }

    /// Every row is listed in OpenCode's order. Entries follow W4.2 from 1 (a completed
    /// pair's two rows are null; the standalone marker counts), and `finished_summary`
    /// follows the plugin's own rule: a summary that stopped on `length` still ends a
    /// completed pair for the runner's counting (any finish value), yet the plugin never
    /// treated it as a finished summary.
    #[test]
    fn the_move_in_list_numbers_every_row_by_w4_2_and_marks_the_plugins_summaries() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path());
        let list = move_in_messages(&db, "ses_a").unwrap();
        let rows: Vec<(String, Value, bool)> = list["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["mid"].as_str().unwrap().to_owned(),
                    row["entry"].clone(),
                    row["finished_summary"].as_bool().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                ("m1".into(), json!(1), false),
                ("m2".into(), json!(2), false),
                ("m3".into(), Value::Null, false),
                ("m4".into(), Value::Null, true),
                ("m5".into(), json!(3), false),
                ("m6".into(), json!(4), false),
                ("m7".into(), json!(5), false),
            ]
        );
        assert_eq!(list["newest"], json!({"mid": "m7", "ordinal": 5}));
        // A summary that stopped on length: the runner's counting still leaves its pair
        // out, and the plugin doesn't mark it.
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE message SET data=json_set(data,'$.finish','length') WHERE id='m4'",
            [],
        )
        .unwrap();
        drop(conn);
        let list = move_in_messages(&db, "ses_a").unwrap();
        let m3_m4: Vec<(Value, Value)> = list["messages"].as_array().unwrap()[2..4]
            .iter()
            .map(|row| (row["entry"].clone(), row["finished_summary"].clone()))
            .collect();
        assert_eq!(
            m3_m4,
            [(Value::Null, json!(false)), (Value::Null, json!(false))]
        );
        assert_eq!(list["newest"]["ordinal"], 5);
    }

    #[test]
    fn the_move_in_list_refuses_a_turn_still_being_written() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path());
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO message VALUES ('m8','ses_a',11,11,'{\"role\":\"assistant\",\"time\":{\"created\":11}}')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO part VALUES ('prt_m8_0','m8','ses_a',11,11,'{\"type\":\"text\",\"text\":\"partial\"}')",
            [],
        )
        .unwrap();
        drop(conn);
        let error = move_in_messages(&db, "ses_a").unwrap_err().to_string();
        assert!(error.contains("unfinished"), "{error}");
        assert!(parse_messages(["--db", "a", "--session", "s"].map(OsString::from)).is_err());
    }

    #[test]
    fn an_existing_certificate_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("certificate.json");
        write_new(&path, &json!({"a":1})).unwrap();
        assert!(write_new(&path, &json!({"a":2})).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\n  \"a\": 1\n}");
    }
}
