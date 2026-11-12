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

use std::ffi::OsString;
use std::path::PathBuf;

use serde_json::{json, Value};
use thalamus_harness_opencode::{http::HolderEndpoint, v2::Client};

pub const SUBCOMMAND: &str = "session-rows";

/// Rows read per page from the server.
const PAGE: u32 = 200;

#[derive(Debug, PartialEq, Eq)]
enum Source {
    /// The module's OpenCode 2 server, through the holder whose record this is.
    Server(PathBuf),
    /// A Pi session's journal file.
    PiJournal(PathBuf),
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    source: Source,
    session: String,
    head: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut attach = None;
    let mut file = None;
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
        session: session.ok_or("--session <id> is required")?,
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
    rows.iter()
        .map(|row| {
            let mut line = json!({"id": row["id"]});
            if crate::runner::store::entry_codec::opencode2::model_role(row).is_some() {
                number += 1;
                line["number"] = json!(number);
            }
            if row["type"] == "compaction" {
                line["compaction"] = json!(true);
            }
            line
        })
        .collect()
}

/// The `--head` line for session `info` (the server's session record), given the models
/// the server offers in the session's folder and the session's `rows`, oldest first: its
/// model, that model's context window, the reserve the runner keeps for the reply (as
/// Setup reports it), the provider rules, and the cursor of its newest entry. The entries
/// are mapped and numbered as the runner maps a session it has just taken over, so
/// the checksum is the one the runner checks when it installs a compaction provider's
/// first view of the moved session (the view names the newest entry it covers).
fn head(info: &Value, models: &[Value], rows: &[Value]) -> Result<Value, String> {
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
    let mut entries =
        crate::neutral::opencode2::entries(rows, 1, &crate::neutral::Known::default()).map_err(
            |unreadable| {
                format!(
                    "message {} can't be read as an entry: {}",
                    unreadable.message, unreadable.reason
                )
            },
        )?;
    crate::neutral::number_session(&mut entries, None);
    let newest = entries.last().map(|entry| {
        cortexkit_role_compaction::read::Cursor::new(
            entry.ordinal,
            entry.mid.clone(),
            entry.digest.clone(),
        )
    });
    Ok(json!({
        "model": model,
        "context_window": context_window,
        "output_reserve": output_reserve,
        "rules": crate::neutral::setup::rules(&model),
        "newest": newest,
    }))
}

/// A read-only client of the server whose holder `record` names, and the connection to the
/// holder its grant lasts for.
async fn client(
    record: &std::path::Path,
) -> Result<(Client, crate::holder::client::ReadGrantConnection), String> {
    let found = crate::holder::record::read_record(record)
        .map_err(|error| format!("reading the holder record: {error}"))?
        .ok_or("there is no holder record there")?;
    let dir = record.parent().ok_or("the holder record has no folder")?;
    let credentials = crate::holder::client::Credentials::of(dir, &found)
        .map_err(|error| format!("reading the holder's secret: {error}"))?;
    let (grant, connection) = crate::holder::client::read_grant(&credentials)
        .await
        .map_err(|error| format!("the holder didn't grant reads: {error}"))?;
    let client = Client::through_holder(HolderEndpoint {
        base_url: grant.endpoint,
        token: grant.token,
        generation: None,
    })
    .map_err(|error| error.to_string())?;
    Ok((client, connection))
}

async fn read(args: &Args) -> Result<Vec<Value>, String> {
    let attach = match &args.source {
        Source::Server(attach) => attach,
        Source::PiJournal(file) => {
            let rows = pi_rows(file, &args.session)?;
            return if args.head {
                Ok(vec![pi_head(&rows)?])
            } else {
                Ok(pi_lines(&rows))
            };
        }
    };
    let (client, _grant) = client(attach).await?;
    let rows = rows(&client, &args.session).await?;
    if args.head {
        let info = client
            .session(&args.session)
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
                session: "ses_1".into(),
                head: true,
            }
        );
        assert_eq!(
            parse(&["--harness", "pi", "--file", "s.jsonl", "--session", "p1"]).unwrap(),
            Args {
                source: Source::PiJournal("s.jsonl".into()),
                session: "p1".into(),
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
