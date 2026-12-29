//! Operator client for assigning retention policies through the running module.

use crate::runner::retention::apply::{
    Outcome, Reply, Request, SessionOutcome, MAX_SESSIONS, OPERATION,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, Principal, RouteTarget};
use thalamus_harness::session_events::SessionRef;

pub const SUBCOMMAND: &str = "retention-apply";

struct Args {
    connection: PathBuf,
    owner: Principal,
    policy: Value,
    sessions_file: PathBuf,
    dry_run: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let (mut connection, mut owner, mut policy, mut sessions_file) = (None, None, None, None);
    let mut dry_run = false;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let slot = match arg.to_str() {
            Some("--connection") => &mut connection,
            Some("--owner-module") => &mut owner,
            Some("--policy-json") => &mut policy,
            Some("--sessions-file") => &mut sessions_file,
            Some("--dry-run") if !dry_run => {
                dry_run = true;
                continue;
            }
            Some("--dry-run") => return Err("--dry-run given more than once".into()),
            _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
        };
        let name = arg.to_string_lossy();
        if slot.is_some() {
            return Err(format!("{name} given more than once"));
        }
        *slot = Some(
            args.next()
                .filter(|value| !value.is_empty() && !value.to_string_lossy().starts_with('-'))
                .ok_or_else(|| format!("{name} needs a value"))?,
        );
    }
    let required =
        |value: Option<OsString>, name: &str| value.ok_or_else(|| format!("{name} is required"));
    let connection = required(connection, "--connection")?.into();
    let owner = required(owner, "--owner-module")?
        .into_string()
        .map_err(|_| "--owner-module must be UTF-8")?;
    let policy = required(policy, "--policy-json")?
        .into_string()
        .map_err(|_| "--policy-json must be UTF-8")?;
    let sessions_file = required(sessions_file, "--sessions-file")?.into();
    let policy: Value =
        serde_json::from_str(&policy).map_err(|error| format!("--policy-json: {error}"))?;
    if !policy.is_object() {
        return Err("--policy-json must be a policy object".into());
    }
    Ok(Args {
        connection,
        owner: Principal::Reserved { module_id: owner },
        policy,
        sessions_file,
        dry_run,
    })
}

fn read_sessions(path: &Path) -> Result<Vec<SessionRef>, String> {
    let content =
        std::fs::read_to_string(path).map_err(|err| format!("{}: {err}", path.display()))?;
    content
        .lines()
        .enumerate()
        .filter_map(|(i, line)| {
            let line = line.trim();
            (!line.is_empty()).then(|| {
                SessionRef::try_from(line)
                    .map_err(|err| format!("{}:{}: {err}", path.display(), i + 1))
            })
        })
        .collect()
}

fn batches<'a>(args: &'a Args, sessions: &'a [SessionRef]) -> impl Iterator<Item = Request> + 'a {
    sessions.chunks(MAX_SESSIONS).map(|refs| Request {
        owner: args.owner.clone(),
        policy: args.policy.clone(),
        sessions: refs.to_vec(),
        dry_run: args.dry_run,
    })
}

#[derive(Default, Serialize)]
struct Counts {
    dry_run: bool,
    applied: usize,
    skipped: usize,
    skipped_sessions: Vec<SessionOutcome>,
}

async fn call(args: &Args, sessions: &[SessionRef], counts: &mut Counts) -> Result<(), String> {
    if sessions.is_empty() {
        return Ok(());
    }
    let consumer = SubcConsumer::connect(&args.connection, ConsumerOptions::default())
        .await
        .map_err(|error| format!("daemon connect: {error}"))?;
    #[derive(Deserialize)]
    struct Envelope {
        result: Reply,
    }
    for (index, request) in batches(args, sessions).enumerate() {
        let body = json!({"method": OPERATION, "params": request});
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new(SUBCOMMAND, ""),
                serde_json::to_vec(&body).expect("a request encodes"),
                CallOptions {
                    timeout: std::time::Duration::from_secs(300),
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|error| format!("batch {}: {error}", index + 1))?;
        let Envelope { result } = serde_json::from_slice(&reply)
            .map_err(|error| format!("batch {}: invalid reply: {error}", index + 1))?;
        if !result
            .sessions
            .iter()
            .map(|row| &row.session_ref)
            .eq(&request.sessions)
        {
            return Err(format!(
                "batch {}: reply does not match the requested sessions",
                index + 1
            ));
        }
        for row in result.sessions {
            match row.outcome {
                Outcome::Applied => counts.applied += 1,
                Outcome::Skipped { .. } => {
                    counts.skipped += 1;
                    counts.skipped_sessions.push(row);
                }
            }
        }
    }
    Ok(())
}

/// Print the outcomes from every completed batch. Exit 2 if the command cannot finish.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|args| {
        let sessions = read_sessions(&args.sessions_file)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let mut counts = Counts {
            dry_run: args.dry_run,
            ..Counts::default()
        };
        let result = runtime.block_on(call(&args, &sessions, &mut counts));
        let json = serde_json::to_string(&counts).expect("counts encode");
        let written = write_all(format!("{json}\n").as_bytes());
        if let Err(error) = &written {
            let scope = if result.is_ok() {
                "the command finished"
            } else {
                "some batches may have completed"
            };
            errln!("{SUBCOMMAND}: {scope}, but couldn't write the counts: {error}");
        }
        result.map(|()| if written.is_ok() { 0 } else { 2 })
    });
    match result {
        Ok(status) => status,
        Err(error) => {
            errln!("{SUBCOMMAND}: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command_args(path: &Path) -> Vec<OsString> {
        [
            "--connection",
            "daemon.json",
            "--owner-module",
            "example",
            "--policy-json",
            r#"{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}"#,
            "--sessions-file",
            path.to_str().unwrap(),
            "--dry-run",
        ]
        .map(OsString::from)
        .into()
    }

    #[test]
    fn retention_apply_cli_reads_refs_in_500_ref_batches() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("refs.txt");
        let contents: String = (0..1001).map(|id| format!("{id:032x}\n")).collect();
        std::fs::write(&file, contents).unwrap();
        let args = parse(command_args(&file)).unwrap();
        let sessions = read_sessions(&args.sessions_file).unwrap();
        let batches: Vec<_> = batches(&args, &sessions).collect();
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.sessions.len())
                .collect::<Vec<_>>(),
            [500, 500, 1]
        );
        assert_eq!(
            batches
                .iter()
                .flat_map(|batch| &batch.sessions)
                .collect::<Vec<_>>(),
            sessions.iter().collect::<Vec<_>>()
        );
        assert!(batches.iter().all(|batch| batch.dry_run
            && json!(batch.owner) == json!({"kind":"reserved","module_id":"example"})
            && batch.policy["keep"]["days"] == 7));
    }

    #[test]
    fn retention_apply_cli_rejects_bad_flags_and_names_the_invalid_ref_line() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("refs.txt");
        std::fs::write(&file, format!("{:032x}\nnot-a-ref\n", 1)).unwrap();
        let mut flags = command_args(&file);
        flags.push("--other".into());
        assert_eq!(parse(flags).err().unwrap(), "unknown argument: --other");
        let error = read_sessions(&file).unwrap_err();
        assert!(
            error.ends_with("refs.txt:2: session_ref must be 32 lowercase hex characters"),
            "{error}"
        );
    }
}
