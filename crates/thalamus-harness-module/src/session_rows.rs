//! `session-rows` reads saved session data offline. The old forms connected to the
//! OpenCode 2 server through the process that keeps it running (the holder). They are
//! refused because the holder's credentials are private to the module.
//!
//! `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]`
//! reads a Pi session's journal read-only, best a stopped copy, and lists its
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
//! `ck-thalamus-harness session-rows --rows <rows.jsonl>` reads the input JSONL a move saved
//! from an OpenCode 2 session one row at a time, oldest first (see [`crate::moved_rows`]).
//! It validates and collects all projected rows before printing; no server is contacted.
//! It prints one JSON object with `id` per row. Entries have a `number`, counted from 1
//! by the same rule the runner uses, and compaction markers have `compaction: true`.
//! A compaction provider can join the list to its records of earlier rows because
//! OpenCode keeps a message's id when it imports a session.

use std::ffi::OsString;
use std::path::PathBuf;

use serde_json::{json, Value};

pub const SUBCOMMAND: &str = "session-rows";

#[derive(Debug, PartialEq, Eq)]
enum Source {
    /// A legacy holder-backed invocation. Recognized so it can be refused explicitly.
    Holder,
    /// A Pi session's journal file.
    PiJournal(PathBuf),
    /// A moved OpenCode 2 session's rows file.
    Rows(PathBuf),
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    source: Source,
    /// The session to read; a rows file is one session's already.
    session: Option<String>,
    head: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let try_here = || crate::cli::try_help(SUBCOMMAND);
    let mut holder = None;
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
                .ok_or(format!("{name} requires a value\n{}", try_here()))
        };
        match arg.to_str() {
            Some("--holder") if holder.is_none() => holder = Some(value("--holder", &mut args)?),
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
                        .map_err(|_| format!("--model must be text\n{}", try_here()))?,
                )
            }
            Some("--directory") if directory.is_none() => {
                directory = Some(
                    value("--directory", &mut args)?
                        .into_string()
                        .map_err(|_| format!("--directory must be text\n{}", try_here()))?,
                )
            }
            Some("--harness") if harness.is_none() => {
                harness = Some(
                    value("--harness", &mut args)?
                        .into_string()
                        .map_err(|_| format!("--harness must be text\n{}", try_here()))?,
                )
            }
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session", &mut args)?
                        .into_string()
                        .map_err(|_| format!("--session must be text\n{}", try_here()))?,
                )
            }
            Some("--head") if !head => head = true,
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    if let Some(rows) = rows {
        if harness.is_some() || file.is_some() || session.is_some() {
            return Err(format!(
                "--rows reads one OpenCode 2 session's rows file: no --harness, --file or --session\n{}",
                try_here()
            ));
        }
        let source = match (head, holder, model, directory) {
            (false, None, None, None) => Source::Rows(rows),
            (false, _, _, _) => {
                return Err(format!(
                    "plain --rows takes no other options\n{}",
                    try_here()
                ));
            }
            (true, Some(_), Some(model), Some(_)) => {
                model
                    .split_once('/')
                    .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
                    .ok_or(format!("--model is <provider>/<id>\n{}", try_here()))?;
                Source::Holder
            }
            (true, _, _, _) => {
                return Err(format!(
                    "plain --rows does not support --head\n{}",
                    try_here()
                ))
            }
        };
        return Ok(Args {
            source,
            session: None,
            head,
        });
    }
    if model.is_some() || directory.is_some() {
        return Err(format!(
            "--model and --directory go only with --rows\n{}",
            try_here()
        ));
    }
    let source = match (harness.as_deref(), holder, file) {
        (None | Some(crate::opencode2::HARNESS), Some(_), None) => Source::Holder,
        (Some("pi"), None, Some(file)) => Source::PiJournal(file),
        (Some("pi"), _, _) => {
            return Err(format!(
                "--harness pi reads --file <journal>, not --holder\n{}",
                try_here()
            ))
        }
        (None | Some(crate::opencode2::HARNESS), _, _) => {
            return Err(format!(
                "use --rows <rows.jsonl> or --harness pi --file <journal> --session <id>\n{}",
                try_here()
            ))
        }
        (Some(other), _, _) => return Err(format!("unknown harness: {other}\n{}", try_here())),
    };
    Ok(Args {
        source,
        session: Some(session.ok_or(format!("--session <id> is required\n{}", try_here()))?),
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
        "rules": model.as_ref().map(|model| crate::neutral::setup::rules(&model.model, None)),
        "model": model,
        "newest": newest,
    }))
}

/// A Pi session's active branch, root to leaf, read from its journal `file`.
fn pi_rows(file: &std::path::Path, session: &str) -> Result<Vec<Value>, String> {
    let rows = crate::runner::store::harness_content::pi_journal(
        crate::runner_assembly::adapters(),
        file,
        session,
    )
    .transcript()?;
    if rows.is_empty() {
        return Err(format!("{} holds no entries", file.display()));
    }
    Ok(rows)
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

fn read(args: &Args) -> Result<Vec<Value>, String> {
    match &args.source {
        Source::Holder => Err("the holder's secret now lives in the module's vault space; read rows from a private copy of the server's store using the saved-rows source instead".into()),
        Source::PiJournal(file) => {
            let session = args.session.as_deref().unwrap_or_default();
            let rows = pi_rows(file, session)?;
            if args.head {
                Ok(vec![pi_head(&rows)?])
            } else {
                Ok(pi_lines(&rows))
            }
        }
        Source::Rows(file) => {
            let mut number = 0u64;
            file_rows(file)?
                .map(|row| Ok(line(&row?, &mut number)))
                .collect()
        }
    }
}

/// The rows of the rows file `file`, oldest first, read one at a time.
fn file_rows(
    file: &std::path::Path,
) -> Result<impl Iterator<Item = Result<Value, String>>, String> {
    let mut lines = crate::moved_rows::Lines::open(file)?;
    Ok(std::iter::from_fn(move || lines.next_row().transpose()))
}

pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln};
    use std::io::Write;

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            errln!("session-rows: {error}");
            return 2;
        }
    };
    let result = read(&args).and_then(|lines| {
        let mut out = std::io::stdout().lock();
        for line in lines {
            out.write_all(format!("{line}\n").as_bytes())
                .map_err(|error| error.to_string())?;
        }
        out.flush().map_err(|error| error.to_string())
    });
    match result {
        Ok(()) => 0,
        Err(error) => {
            errln!("session-rows: {error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holder_sources_refuse_before_reading_files_or_requesting_a_grant() {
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
            let error = read(&args).unwrap_err();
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
        let mut number = 0;
        assert_eq!(
            rows.iter()
                .map(|row| line(row, &mut number))
                .collect::<Vec<_>>(),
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
    fn arguments_are_checked_before_anything_is_read() {
        let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
        assert_eq!(
            parse(&["--holder", "a.json", "--session", "ses_1", "--head"]).unwrap(),
            Args {
                source: Source::Holder,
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
        // The old attach-file option must stay unrecognized.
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

    #[test]
    fn a_rows_file_lists_its_entries_and_markers_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("rows.jsonl");
        let rows = moved_rows();
        let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(&file, text).unwrap();
        let args = parse(vec!["--rows".into(), file.clone().into_os_string()]).unwrap();
        assert_eq!(
            read(&args).unwrap(),
            [
                json!({"id": "u1", "number": 1}),
                json!({"id": "a1", "number": 2}),
                json!({"id": "i1"}),
                json!({"id": "u2", "number": 3}),
                json!({"id": "a2", "number": 4}),
                json!({"id": "c1", "compaction": true}),
                json!({"id": "u3", "number": 5}),
                json!({"id": "a3", "number": 6}),
            ]
        );
        std::fs::write(&file, format!("{}\nnot json\n", rows[0])).unwrap();
        assert!(read(&args).unwrap_err().contains("line 2"));
    }

    #[test]
    fn rows_arguments_distinguish_plain_rows_from_the_refused_holder_form() {
        let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
        assert_eq!(
            parse(&["--rows", "r.jsonl"]).unwrap(),
            Args {
                source: Source::Rows("r.jsonl".into()),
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
                source: Source::Holder,
                session: None,
                head: true,
            }
        );
        // Plain saved rows need no holder or model.
        assert!(parse(&["--rows", "r.jsonl", "--holder", "h.json"]).is_err());
        assert!(parse(&["--rows", "r.jsonl", "--model", "a/b"]).is_err());
        // Only the complete legacy form gets the holder refusal.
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
