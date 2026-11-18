//! `session-rows`: every row of a session on the module's OpenCode 2 server, in the
//! server's order, as JSON lines `{"id", "number", "compaction"}`. `number` is the row's
//! transcript number when it is an entry, counted from 1 by the same rule the runner
//! numbers entries with, and is absent otherwise; `compaction` is `true` on OpenCode's
//! compaction marker rows. A compaction provider joins this list with its own records of
//! a session's earlier rows when the session moves onto the runner, since OpenCode keeps
//! each message's id when it imports a session.
//!
//! With `--head`, it prints one line instead: the session's model, the facts the runner
//! sends its compaction provider at Setup (the model's context window, the output
//! reserve and the provider rules), and the cursor of its newest entry (`newest`:
//! number, message id and the entry checksum the runner computes), read from the same
//! server the runner reads them from.
//!
//! `ck-thalamus-harness session-rows --holder <record> --session <id> [--head]` reads
//! through the server's holder: `<record>` is its holder record
//! (`holders/opencode2.json` in the module's data folder), and the holder's secret beside it
//! proves this command to the holder, which grants it reads, never changes, for as long as
//! the command runs. The command never learns the server's own address or password. The
//! holder runs while its server does, with the module running or not.
//!
//! `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]`
//! reads a Pi session's journal read-only instead, best a stopped copy, and lists its
//! active branch from the root to the leaf in the shape Magic Context's move-in reads:
//! `{"mid", "entry", "pi": {"type", "role", "has_tool_call_id"}}`. `mid` is the journal
//! entry's id and `pi.type` its `type`; only message, custom message and branch summary
//! entries have an `entry` number. A message entry also names its `message.role`, and a
//! tool result whether it names the call it answers (`has_tool_call_id`). A provider
//! moving the session in needs both to rebuild the numbers Pi's own compaction plugin
//! showed the model before each message part (the numbers its summaries and `ctx_reduce`
//! calls refer to): that plugin folds a tool result that names its call into the message
//! after it, and skips one that names none. With `--head` it prints the newest entry's
//! cursor and the model of the branch's newest model change,
//! with that model's provider rules; a journal holds no context window, which the head
//! reports when it attaches.
//!
//! `ck-thalamus-harness session-rows --rows <rows.jsonl>` lists a moved session from the
//! rows file a move saved (one message per line, oldest first, as the server's API serves
//! them; [`crate::moved_rows`]) instead of from a server, with the same lines the server
//! source gives for the same rows. The file is read as a stream. With `--head` it also
//! needs the session's model and folder, which the file doesn't hold, and that model's
//! limits: `--head --holder <record> --model <provider>/<id> --directory <folder>`, where
//! the holder is asked only for the folder's model list.

use std::ffi::OsString;
use std::path::PathBuf;

use serde_json::{json, Value};
use thalamus_harness_opencode::v2::Client;

pub const SUBCOMMAND: &str = "session-rows";

/// Rows read per page from the server.
const PAGE: u32 = 200;

#[derive(Debug, PartialEq, Eq)]
enum Source {
    /// The module's OpenCode 2 server, through the holder whose record this is.
    Server(PathBuf),
    /// A Pi session's journal file.
    PiJournal(PathBuf),
    /// A moved OpenCode 2 session's rows file, and with `--head` where its model's limits
    /// are read.
    Rows { file: PathBuf, head: Option<HeadOf> },
}

/// What `--head` needs besides a rows file: the server's holder record, to read the model
/// list through, and the session's model (provider and id) and folder.
#[derive(Debug, PartialEq, Eq)]
struct HeadOf {
    holder: PathBuf,
    provider: String,
    model: String,
    directory: String,
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    source: Source,
    /// The session to read; a rows file is one session's already.
    session: Option<String>,
    head: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut attach = None;
    let mut file = None;
    let mut rows = None;
    let mut model: Option<String> = None;
    let mut directory: Option<String> = None;
    let mut harness: Option<String> = None;
    let mut session = None;
    let mut head = false;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let value = |name: &str, args: &mut std::vec::IntoIter<OsString>| {
            args.next()
                .filter(|v| !v.is_empty())
                .ok_or(format!("{name} requires a value"))
        };
        match arg.to_str() {
            Some("--holder") if attach.is_none() => {
                attach = Some(PathBuf::from(value("--holder", &mut args)?))
            }
            Some("--file") if file.is_none() => {
                file = Some(PathBuf::from(value("--file", &mut args)?))
            }
            Some("--rows") if rows.is_none() => {
                rows = Some(PathBuf::from(value("--rows", &mut args)?))
            }
            Some("--model") if model.is_none() => {
                model = Some(
                    value("--model", &mut args)?
                        .into_string()
                        .map_err(|_| "--model must be text")?,
                )
            }
            Some("--directory") if directory.is_none() => {
                directory = Some(
                    value("--directory", &mut args)?
                        .into_string()
                        .map_err(|_| "--directory must be text")?,
                )
            }
            Some("--harness") if harness.is_none() => {
                harness = Some(
                    value("--harness", &mut args)?
                        .into_string()
                        .map_err(|_| "--harness must be text")?,
                )
            }
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session", &mut args)?
                        .into_string()
                        .map_err(|_| "--session must be text")?,
                )
            }
            Some("--head") if !head => head = true,
            _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
        }
    }
    if let Some(rows) = rows {
        if harness.is_some() || file.is_some() || session.is_some() {
            return Err(
                "--rows reads one OpenCode 2 session's rows file: no --harness, --file or --session"
                    .into(),
            );
        }
        let head_of = match (head, attach, model, directory) {
            (false, None, None, None) => None,
            (false, _, _, _) => {
                return Err("--holder, --model and --directory go with --rows only for --head".into())
            }
            (true, Some(holder), Some(model), Some(directory)) => {
                let (provider, model) = model
                    .split_once('/')
                    .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
                    .ok_or("--model is <provider>/<id>")?;
                Some(HeadOf {
                    holder,
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    directory,
                })
            }
            (true, _, _, _) => {
                return Err(
                    "--rows with --head needs --holder <record>, --model <provider>/<id> and --directory <folder>"
                        .into(),
                )
            }
        };
        return Ok(Args {
            source: Source::Rows {
                file: rows,
                head: head_of,
            },
            session: None,
            head,
        });
    }
    if model.is_some() || directory.is_some() {
        return Err("--model and --directory go only with --rows".into());
    }
    let source = match (harness.as_deref(), attach, file) {
        (None | Some(crate::opencode2::HARNESS), Some(attach), None) => Source::Server(attach),
        (Some("pi"), None, Some(file)) => Source::PiJournal(file),
        (Some("pi"), _, _) => {
            return Err("--harness pi reads --file <journal>, not --holder".into())
        }
        (None | Some(crate::opencode2::HARNESS), _, _) => {
            return Err("--holder <record> is required, without --file".into())
        }
        (Some(other), _, _) => return Err(format!("unknown harness: {other}")),
    };
    Ok(Args {
        source,
        session: Some(session.ok_or("--session <id> is required")?),
        head,
    })
}

/// The list's line for each of a Pi branch's `rows`, root to leaf: message, custom
/// message and branch summary entries are numbered from 1 in order, the rule the runner
/// numbers a hosted Pi session's entries by.
fn pi_lines(rows: &[Value]) -> Vec<Value> {
    let mut number = 0u64;
    rows.iter()
        .map(|row| {
            let mut pi = json!({"type": row["type"]});
            if row["type"] == "message" {
                let message = &row["message"];
                pi["role"] = message["role"].clone();
                if message["role"] == "toolResult" {
                    pi["has_tool_call_id"] = json!(message["toolCallId"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty()));
                }
            }
            let mut line = json!({"mid": row["id"]});
            if matches!(
                row["type"].as_str(),
                Some("message" | "custom_message" | "branch_summary")
            ) {
                number += 1;
                line["entry"] = json!(number);
            }
            line["pi"] = pi;
            line
        })
        .collect()
}

/// The `--head` line for a Pi branch's `rows`, root to leaf: the cursor of its newest
/// entry, mapped and numbered as the runner maps a session it has just taken over (no
/// tool-result deliveries or attributed replies of its own yet), and the model of its
/// newest model change with that model's provider rules.
fn pi_head(rows: &[Value]) -> Result<Value, String> {
    let mut entries = crate::neutral::pi::entries(rows, 1, &crate::neutral::Known::default())
        .map_err(|unreadable| {
            format!(
                "entry {} can't be read as an entry: {}",
                unreadable.message, unreadable.reason
            )
        })?;
    crate::neutral::number_session(&mut entries, None);
    let newest = entries.last().map(|entry| {
        cortexkit_role_compaction::read::Cursor::new(
            entry.ordinal,
            entry.mid.clone(),
            entry.digest.clone(),
        )
    });
    let model = rows
        .iter()
        .rev()
        .find(|row| row["type"] == "model_change")
        .and_then(|row| {
            Some(cortexkit_role_compaction::setup::ModelRef::new(
                row["provider"].as_str()?,
                row["modelId"].as_str()?,
            ))
        });
    Ok(json!({
        "rules": model.as_ref().map(crate::neutral::setup::rules),
        "model": model,
        "newest": newest,
    }))
}

/// A Pi session's active branch, root to leaf, read from its journal `file`.
fn pi_rows(file: &std::path::Path, session: &str) -> Result<Vec<Value>, String> {
    let rows = crate::runner::store::harness_content::pi_journal(file, session).transcript()?;
    if rows.is_empty() {
        return Err(format!("{} holds no entries", file.display()));
    }
    Ok(rows)
}

/// The list's line for each of `rows`, oldest first: entries are numbered from 1 in
/// order, by the rule the runner stores them with.
fn lines(rows: &[Value]) -> Vec<Value> {
    let mut number = 0u64;
    rows.iter().map(|row| line(row, &mut number)).collect()
}

/// The list's line for `row`, given `number`, the number of the entry before it, which
/// it advances when `row` is an entry.
fn line(row: &Value, number: &mut u64) -> Value {
    let mut line = json!({"id": row["id"]});
    if crate::runner::store::entry_codec::opencode2::model_role(row).is_some() {
        *number += 1;
        line["number"] = json!(*number);
    }
    if row["type"] == "compaction" {
        line["compaction"] = json!(true);
    }
    line
}

/// The cursor of the newest entry of a session's `rows`, oldest first, mapped and
/// numbered as the runner maps a session it has just taken over. The rows are read one
/// at a time and only the newest entry is kept: its parts are numbered from one above
/// the numbered parts of every entry before it, which is what numbering the whole session
/// by position gives it.
fn newest_cursor<R: std::borrow::Borrow<Value>>(
    rows: impl IntoIterator<Item = Result<R, String>>,
) -> Result<Option<cortexkit_role_compaction::read::Cursor>, String> {
    let known = crate::neutral::Known::default();
    let mut ordinal = 0u64;
    let mut numbered = 0u64;
    let mut newest = None;
    for (index, row) in rows.into_iter().enumerate() {
        let row = row?;
        let entry = crate::neutral::opencode2::entry(index, row.borrow(), ordinal + 1, &known)
            .map_err(|unreadable| {
                format!(
                    "message {} can't be read as an entry: {}",
                    unreadable.message, unreadable.reason
                )
            })?;
        if let Some(entry) = entry {
            ordinal += 1;
            let before = numbered;
            numbered += crate::neutral::numbered_parts(&entry);
            newest = Some((entry, before));
        }
    }
    Ok(newest.map(|(entry, before)| {
        let mut one = [entry];
        crate::neutral::number(before, &mut one);
        let [entry] = one;
        cortexkit_role_compaction::read::Cursor::new(entry.ordinal, entry.mid, entry.digest)
    }))
}

/// The `--head` line for session `info` (the server's session record), given the models
/// the server offers in the session's folder and the session's `rows`, oldest first: its
/// model, that model's context window, the reserve the runner keeps for the reply (as
/// Setup reports it), the provider rules, and the cursor of its newest entry. The entries
/// are mapped and numbered as the runner maps a session it has just taken over, so
/// the checksum is the one the runner checks when it installs a compaction provider's
/// first view of the moved session (the view names the newest entry it covers).
fn head(info: &Value, models: &[Value], rows: &[Value]) -> Result<Value, String> {
    head_line(info, models, newest_cursor(rows.iter().map(Ok))?)
}

/// The `--head` line for session `info`, given the models the server offers in its folder
/// and its `newest` entry's cursor.
fn head_line(
    info: &Value,
    models: &[Value],
    newest: Option<cortexkit_role_compaction::read::Cursor>,
) -> Result<Value, String> {
    let provider = info["model"]["providerID"]
        .as_str()
        .ok_or("the session names no model")?;
    let id = info["model"]["id"]
        .as_str()
        .ok_or("the session names no model")?;
    let listed = models
        .iter()
        .find(|model| {
            model["providerID"] == provider && (model["id"] == id || model["modelID"] == id)
        })
        .ok_or_else(|| {
            format!("the server offers no model {provider}/{id} in the session's folder")
        })?;
    let (Some(context_window), Some(output_limit)) = (
        listed["limit"]["context"].as_u64(),
        listed["limit"]["output"].as_u64(),
    ) else {
        return Err(format!("the server lists no limits for {provider}/{id}"));
    };
    let output_reserve = crate::runner::compaction::output_reserve(context_window, output_limit);
    let model = cortexkit_role_compaction::setup::ModelRef::new(provider, id);
    Ok(json!({
        "model": model,
        "context_window": context_window,
        "output_reserve": output_reserve,
        "rules": crate::neutral::setup::rules(&model),
        "newest": newest,
    }))
}

/// Offline commands cannot attest as the module to read its private vault space.
async fn client(
    _record: &std::path::Path,
) -> Result<(Client, crate::holder::client::ReadGrantConnection), String> {
    Err("the holder's secret now lives in the module's vault space; read rows from a private copy of the server's store using the saved-rows source instead".into())
}

async fn read(args: &Args) -> Result<Vec<Value>, String> {
    let session = args.session.as_deref().unwrap_or_default();
    let attach = match &args.source {
        Source::Server(attach) => attach,
        Source::PiJournal(file) => {
            let rows = pi_rows(file, session)?;
            return if args.head {
                Ok(vec![pi_head(&rows)?])
            } else {
                Ok(pi_lines(&rows))
            };
        }
        Source::Rows { file, head: None } => {
            let mut number = 0u64;
            return file_rows(file)?
                .map(|row| Ok(line(&row?, &mut number)))
                .collect();
        }
        Source::Rows {
            file,
            head: Some(of),
        } => {
            let (client, _grant) = client(&of.holder).await?;
            let newest = newest_cursor(file_rows(file)?)?;
            let models = client
                .models(&of.directory)
                .await
                .map_err(|error| error.to_string())?;
            let info = json!({"model": {"providerID": of.provider, "id": of.model}});
            return Ok(vec![head_line(&info, &models, newest)?]);
        }
    };
    let (client, _grant) = client(attach).await?;
    let rows = rows(&client, session).await?;
    if args.head {
        let info = client
            .session(session)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("the server holds no such session")?;
        let directory = info["location"]["directory"]
            .as_str()
            .ok_or("the session has no folder")?;
        let models = client
            .models(directory)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(vec![head(&info, &models, &rows)?]);
    }
    Ok(lines(&rows))
}

/// The rows of the rows file `file`, oldest first, read one at a time.
fn file_rows(
    file: &std::path::Path,
) -> Result<impl Iterator<Item = Result<Value, String>>, String> {
    let mut lines = crate::moved_rows::Lines::open(file)?;
    Ok(std::iter::from_fn(move || lines.next_row().transpose()))
}

/// Every row of `session`, oldest first.
async fn rows(client: &Client, session: &str) -> Result<Vec<Value>, String> {
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let (rows, cursors) = client
            .messages(session, "asc", cursor.as_deref(), PAGE)
            .await
            .map_err(|error| error.to_string())?;
        all.extend(rows);
        match cursors["next"].as_str() {
            Some(next) => cursor = Some(next.to_owned()),
            None => return Ok(all),
        }
    }
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("session-rows: {error}");
            return 2;
        }
    };
    let read = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())
        .and_then(|runtime| runtime.block_on(read(&args)));
    match read {
        Ok(lines) => {
            for line in lines {
                println!("{line}");
            }
            0
        }
        Err(error) => {
            eprintln!("session-rows: {error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn holder_sources_refuse_before_reading_files_or_requesting_a_grant() {
        for args in [
            vec!["--holder", "/missing/holder.json", "--session", "one"],
            vec![
                "--rows",
                "/missing/rows.jsonl",
                "--head",
                "--holder",
                "/missing/holder.json",
                "--model",
                "test/model",
                "--directory",
                "/project",
            ],
        ] {
            let args = parse(args.into_iter().map(OsString::from).collect()).unwrap();
            let error = read(&args).await.unwrap_err();
            assert!(error.contains("secret now lives in the module's vault space"));
            assert!(error.contains("private copy of the server's store"));
        }
    }

    #[test]
    fn rows_are_numbered_as_entries_and_markers_are_named() {
        let rows = [
            json!({"id": "u1", "type": "user"}),
            json!({"id": "a1", "type": "assistant"}),
            json!({"id": "c1", "type": "compaction"}),
            json!({"id": "i1", "type": "idle"}),
            json!({"id": "s1", "type": "synthetic"}),
            json!({"id": "b1", "type": "shell", "metadata": {"background": true}}),
            json!({"id": "a2", "type": "assistant"}),
        ];
        assert_eq!(
            lines(&rows),
            [
                json!({"id": "u1", "number": 1}),
                json!({"id": "a1", "number": 2}),
                json!({"id": "c1", "compaction": true}),
                json!({"id": "i1"}),
                json!({"id": "s1", "number": 3}),
                json!({"id": "b1"}),
                json!({"id": "a2", "number": 4}),
            ]
        );
    }

    #[test]
    fn head_names_the_sessions_model_its_limits_and_rules() {
        let info = json!({"model": {"providerID": "anthropic", "id": "claude-opus-5-5"}});
        let models = [
            json!({"providerID": "anthropic", "id": "claude-sonnet-5-5",
                "limit": {"context": 200_000, "output": 64_000}}),
            json!({"providerID": "anthropic", "id": "claude-opus-5-5",
                "limit": {"context": 1_000_000, "output": 128_000}}),
        ];
        let rows = [
            json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "first"}),
            json!({"id": "a1", "type": "assistant", "time": {"created": 2, "completed": 3},
                "finish": "stop", "content": [{"type": "text", "text": "one"}]}),
        ];
        let line = head(&info, &models, &rows).unwrap();
        // The newest entry's cursor is the one the runner computes for the same rows.
        let mut entries =
            crate::neutral::opencode2::entries(&rows, 1, &crate::neutral::Known::default())
                .unwrap();
        crate::neutral::number_session(&mut entries, None);
        assert_eq!(line["newest"]["ordinal"], 2);
        assert_eq!(line["newest"]["mid"], "a1");
        assert_eq!(line["newest"]["digest"], entries[1].digest.to_string());
        assert_eq!(line["model"]["provider"], "anthropic");
        assert_eq!(line["model"]["model"], "claude-opus-5-5");
        assert_eq!(line["context_window"], 1_000_000);
        assert_eq!(line["output_reserve"], 128_000);
        assert!(line["rules"].is_object(), "{line}");
        let unlisted = json!({"model": {"providerID": "anthropic", "id": "claude-haiku-5-5"}});
        assert!(head(&unlisted, &models, &rows).is_err());
    }

    #[test]
    fn arguments_are_checked_before_anything_is_read() {
        let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
        assert_eq!(
            parse(&["--holder", "a.json", "--session", "ses_1", "--head"]).unwrap(),
            Args {
                source: Source::Server("a.json".into()),
                session: Some("ses_1".into()),
                head: true,
            }
        );
        assert_eq!(
            parse(&["--harness", "pi", "--file", "s.jsonl", "--session", "p1"]).unwrap(),
            Args {
                source: Source::PiJournal("s.jsonl".into()),
                session: Some("p1".into()),
                head: false,
            }
        );
        assert!(parse(&["--holder", "a.json"]).is_err());
        assert!(parse(&["--holder", "a.json", "--session", "s", "--bad"]).is_err());
        assert!(parse(&["--holder", "a", "--holder", "b", "--session", "s"]).is_err());
        assert!(parse(&["--session"]).is_err());
        assert!(parse(&["--harness", "pi", "--holder", "a", "--session", "s"]).is_err());
        // The attach file and its password are gone: the server is read through its holder.
        assert!(parse(&["--attach", "a.json", "--session", "s"]).is_err());
        assert!(parse(&["--file", "s.jsonl", "--session", "s"]).is_err());
        assert!(parse(&["--harness", "codex", "--file", "f", "--session", "s"]).is_err());
    }

    /// Rows of a moved session in the shapes the runner numbers: prompts, replies with a
    /// tool call and reasoning, a marker, and rows the model never sees.
    fn moved_rows() -> Vec<Value> {
        let reply = |id: &str, created: u64, text: &str| {
            json!({"id": id, "type": "assistant", "time": {"created": created, "completed": created + 1},
                "finish": "stop", "content": [
                    {"type": "reasoning", "text": "thinking"},
                    {"type": "tool", "id": format!("call_{id}"), "name": "read",
                        "state": {"status": "completed", "input": {"path": "a"},
                            "content": [{"type": "text", "text": "file"}]}},
                    {"type": "text", "text": text}]})
        };
        vec![
            json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "first"}),
            reply("a1", 2, "one"),
            json!({"id": "i1", "type": "idle", "time": {"created": 4}}),
            json!({"id": "u2", "type": "user", "time": {"created": 5}, "text": "second"}),
            reply("a2", 6, "two"),
            json!({"id": "c1", "type": "compaction", "time": {"created": 8}}),
            json!({"id": "u3", "type": "user", "time": {"created": 9}, "text": "third"}),
            reply("a3", 10, "three"),
        ]
    }

    /// A rows file gives the lines the server source gives for the same rows, read with
    /// no server.
    #[tokio::test]
    async fn a_rows_file_lists_the_lines_the_server_source_lists() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("rows.jsonl");
        let rows = moved_rows();
        let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(&file, text).unwrap();
        let args = Args {
            source: Source::Rows {
                file: file.clone(),
                head: None,
            },
            session: None,
            head: false,
        };
        let listed = read(&args).await.unwrap();
        assert_eq!(listed, lines(&rows));
        assert_eq!(listed[7], json!({"id": "a3", "number": 6}));
        assert_eq!(listed[5], json!({"id": "c1", "compaction": true}));
        std::fs::write(&file, format!("{}\nnot json\n", rows[0])).unwrap();
        assert!(read(&args).await.unwrap_err().contains("line 2"));
    }

    /// The newest entry's cursor, computed a row at a time, is the one numbering the
    /// whole session gives it.
    #[test]
    fn the_newest_cursor_read_row_by_row_is_the_whole_sessions() {
        let rows = moved_rows();
        let mut entries =
            crate::neutral::opencode2::entries(&rows, 1, &crate::neutral::Known::default())
                .unwrap();
        crate::neutral::number_session(&mut entries, None);
        let newest = entries.last().unwrap();
        let cursor = newest_cursor(rows.iter().map(Ok)).unwrap().unwrap();
        assert_eq!(
            cursor,
            cortexkit_role_compaction::read::Cursor::new(
                newest.ordinal,
                newest.mid.clone(),
                newest.digest.clone()
            )
        );
        assert_eq!(newest.ordinal, 6);
        // The newest entry's numbers follow every earlier entry's, so its checksum isn't
        // the one it would have numbered alone.
        let mut alone =
            crate::neutral::opencode2::entries(&rows[7..], 6, &crate::neutral::Known::default())
                .unwrap();
        crate::neutral::number_session(&mut alone, None);
        assert_ne!(alone[0].digest, newest.digest);
        assert_eq!(
            newest_cursor(Vec::<Result<Value, String>>::new()).unwrap(),
            None
        );
    }

    #[test]
    fn a_rows_source_takes_a_holder_model_and_folder_only_for_its_head() {
        let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
        assert_eq!(
            parse(&["--rows", "r.jsonl"]).unwrap(),
            Args {
                source: Source::Rows {
                    file: "r.jsonl".into(),
                    head: None
                },
                session: None,
                head: false,
            }
        );
        assert_eq!(
            parse(&[
                "--rows",
                "r.jsonl",
                "--head",
                "--holder",
                "h.json",
                "--model",
                "anthropic/claude-opus-5-5",
                "--directory",
                "/w"
            ])
            .unwrap(),
            Args {
                source: Source::Rows {
                    file: "r.jsonl".into(),
                    head: Some(HeadOf {
                        holder: "h.json".into(),
                        provider: "anthropic".into(),
                        model: "claude-opus-5-5".into(),
                        directory: "/w".into(),
                    })
                },
                session: None,
                head: true,
            }
        );
        // Without --head no holder is used, so none is taken.
        assert!(parse(&["--rows", "r.jsonl", "--holder", "h.json"]).is_err());
        assert!(parse(&["--rows", "r.jsonl", "--model", "a/b"]).is_err());
        // --head needs all three.
        assert!(parse(&["--rows", "r", "--head", "--holder", "h", "--model", "a/b"]).is_err());
        assert!(parse(&[
            "--rows",
            "r",
            "--head",
            "--holder",
            "h",
            "--model",
            "no-provider",
            "--directory",
            "/w"
        ])
        .is_err());
        // One source only, and a rows file is one session's already.
        assert!(parse(&["--rows", "r", "--session", "s"]).is_err());
        assert!(parse(&["--rows", "r", "--harness", "pi"]).is_err());
        assert!(parse(&["--rows", "r", "--rows", "q"]).is_err());
        assert!(parse(&["--rows", "r", "--bad"]).is_err());
        assert!(parse(&["--holder", "h", "--session", "s", "--model", "a/b"]).is_err());
    }

    /// A Pi journal's active branch is listed root to leaf: every entry with its kind,
    /// messages, custom messages and branch summaries numbered, an abandoned branch left
    /// out, and the head names the newest entry and the newest model change's model.
    #[test]
    fn a_pi_journal_lists_its_active_branch_with_kinds_and_numbers() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let at = "2026-11-04T10:00:00.000Z";
        let rows = [
            json!({"type": "session", "version": 3, "id": "p1", "timestamp": at, "cwd": "/w"}),
            json!({"type": "model_change", "id": "m1", "parentId": null, "timestamp": at,
                "provider": "anthropic", "modelId": "claude-opus-5-5"}),
            json!({"type": "message", "id": "s1", "parentId": "m1", "timestamp": at,
                "message": {"role": "system", "content": "system"}}),
            json!({"type": "message", "id": "u1", "parentId": "s1", "timestamp": at,
                "message": {"role": "user", "content": "one", "timestamp": 1}}),
            json!({"type": "message", "id": "x1", "parentId": "u1", "timestamp": at,
                "message": {"role": "user", "content": "abandoned", "timestamp": 1}}),
            json!({"type": "message", "id": "a1", "parentId": "u1", "timestamp": at,
                "message": {"role": "assistant", "content": [{"type": "toolCall", "id": "call1",
                    "name": "read", "arguments": {}}], "stopReason": "toolUse", "timestamp": 2}}),
            json!({"type": "message", "id": "r1", "parentId": "a1", "timestamp": at,
                "message": {"role": "toolResult", "toolCallId": "call1", "toolName": "read",
                    "content": [{"type": "text", "text": "done"}], "isError": false, "timestamp": 3}}),
            json!({"type": "message", "id": "r2", "parentId": "r1", "timestamp": at,
                "message": {"role": "toolResult", "toolCallId": "", "toolName": "read",
                    "content": [{"type": "text", "text": "orphan"}], "isError": false, "timestamp": 3}}),
            json!({"type": "compaction", "id": "c1", "parentId": "r2", "timestamp": at,
                "summary": "s", "firstKeptEntryId": "a1", "tokensBefore": 0}),
            json!({"type": "custom_message", "id": "n1", "parentId": "c1", "timestamp": at,
                "customType": "cortexkit:note", "content": "note", "display": true}),
        ];
        let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(&file, text).unwrap();
        let rows = pi_rows(&file, "p1").unwrap();
        assert_eq!(
            pi_lines(&rows),
            [
                json!({"mid": "m1", "pi": {"type": "model_change"}}),
                json!({"mid": "s1", "entry": 1, "pi": {"type": "message", "role": "system"}}),
                json!({"mid": "u1", "entry": 2, "pi": {"type": "message", "role": "user"}}),
                json!({"mid": "a1", "entry": 3, "pi": {"type": "message", "role": "assistant"}}),
                json!({"mid": "r1", "entry": 4,
                    "pi": {"type": "message", "role": "toolResult", "has_tool_call_id": true}}),
                json!({"mid": "r2", "entry": 5,
                    "pi": {"type": "message", "role": "toolResult", "has_tool_call_id": false}}),
                json!({"mid": "c1", "pi": {"type": "compaction"}}),
                json!({"mid": "n1", "entry": 6, "pi": {"type": "custom_message"}}),
            ]
        );
        let head = pi_head(&rows).unwrap();
        assert_eq!(head["newest"]["ordinal"], 6, "{head}");
        assert_eq!(head["newest"]["mid"], "n1", "{head}");
        assert_eq!(head["model"]["provider"], "anthropic", "{head}");
        assert!(head["rules"].is_object(), "{head}");
    }
}
