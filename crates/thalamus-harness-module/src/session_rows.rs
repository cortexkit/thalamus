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
//! `ck-thalamus-harness session-rows --attach <file> --session <id> [--head]` reads the
//! server's address and password from its owner-only attach file
//! (`opencode2-attach.json` in the module's data folder), so the module must be running.

use std::ffi::OsString;
use std::path::PathBuf;

use serde_json::{json, Value};
use thalamus_harness_opencode::{runner::ServerEndpoint, v2::Client};

pub const SUBCOMMAND: &str = "session-rows";

/// Rows read per page from the server.
const PAGE: u32 = 200;

#[derive(Debug, PartialEq, Eq)]
struct Args {
    attach: PathBuf,
    session: String,
    head: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut attach = None;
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
            Some("--attach") if attach.is_none() => {
                attach = Some(PathBuf::from(value("--attach", &mut args)?))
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
    Ok(Args {
        attach: attach.ok_or("--attach <file> is required")?,
        session: session.ok_or("--session <id> is required")?,
        head,
    })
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
/// are mapped and numbered as the runner maps a session no module has sent to yet, so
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

fn client(args: &Args) -> Result<Client, String> {
    let attach: Value = serde_json::from_slice(
        &std::fs::read(&args.attach)
            .map_err(|error| format!("reading the attach file: {error}"))?,
    )
    .map_err(|error| format!("the attach file is not JSON: {error}"))?;
    let endpoint = ServerEndpoint {
        base_url: attach["url"]
            .as_str()
            .ok_or("the attach file has no url")?
            .to_owned(),
        password: attach["password"]
            .as_str()
            .ok_or("the attach file has no password")?
            .to_owned(),
    };
    Client::new(endpoint).map_err(|error| error.to_string())
}

async fn read(args: &Args) -> Result<Vec<Value>, String> {
    let client = client(args)?;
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
        assert_eq!(line["newest"]["digest"], entries[1].digest.as_str());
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
            parse(&["--attach", "a.json", "--session", "ses_1", "--head"]).unwrap(),
            Args {
                attach: "a.json".into(),
                session: "ses_1".into(),
                head: true,
            }
        );
        assert!(parse(&["--attach", "a.json"]).is_err());
        assert!(parse(&["--attach", "a.json", "--session", "s", "--bad"]).is_err());
        assert!(parse(&["--attach", "a", "--attach", "b", "--session", "s"]).is_err());
        assert!(parse(&["--session"]).is_err());
    }
}
