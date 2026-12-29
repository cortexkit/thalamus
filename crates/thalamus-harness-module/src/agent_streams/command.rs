//! `ck-thalamus-harness restore-agents`: the operator's client for the running module's
//! `agent_streams.restore` operation. It reaches the module the way `ck` reaches a
//! module's management surface, as an unscoped direct consumer of the daemon, prints what
//! the module would rebuild, and then, unless `--dry-run`, has it rebuild that.
use std::ffi::OsString;
use std::path::PathBuf;

pub const SUBCOMMAND: &str = "restore-agents";

const USAGE: &str =
    "ck-thalamus-harness restore-agents --connection <connection-file> [--session <session-ref>]... [--dry-run]";

/// How long one restore call may take: each session's stream is read from Engram and
/// replayed, which for a long history can take minutes.
const CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

#[derive(Debug, PartialEq, Eq)]
pub struct Args {
    pub connection: PathBuf,
    pub sessions: Vec<String>,
    pub dry_run: bool,
}

pub fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut args = args.into_iter();
    let (mut connection, mut sessions, mut dry_run) = (None, Vec::new(), false);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .filter(|value| !value.is_empty() && !value.to_string_lossy().starts_with('-'))
                .ok_or_else(|| format!("{name} needs a value\n{USAGE}"))
        };
        match arg.to_str() {
            Some("--connection") => {
                if connection
                    .replace(PathBuf::from(value("--connection")?))
                    .is_some()
                {
                    return Err(format!("--connection given more than once\n{USAGE}"));
                }
            }
            Some("--session") => sessions.push(value("--session")?.to_string_lossy().into_owned()),
            Some("--dry-run") => dry_run = true,
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{USAGE}",
                    arg.to_string_lossy()
                ))
            }
        }
    }
    Ok(Args {
        connection: connection.ok_or_else(|| format!("--connection is required\n{USAGE}"))?,
        sessions,
        dry_run,
    })
}

/// Run the command; the process exit code. 0: every session listed was present or was
/// rebuilt; 1: the module refused one; 2: the command couldn't run.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            errln!("{error}");
            if !error.contains("Try '") {
                errln!("{}", crate::cli::try_help(SUBCOMMAND));
            }
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            errln!("restore-agents: {error}");
            return 2;
        }
    };
    runtime.block_on(async {
        let consumer = match subc_client_rs::SubcConsumer::connect(
            &args.connection,
            subc_client_rs::ConsumerOptions::default(),
        )
        .await
        {
            Ok(consumer) => consumer,
            Err(error) => {
                errln!("restore-agents: daemon connect: {error}");
                return 2;
            }
        };
        let call = |dry_run: bool| {
            let body = serde_json::json!({
                "method": super::RESTORE_OPERATION,
                "params": {
                    "dry_run": dry_run,
                    "sessions": (!args.sessions.is_empty()).then_some(&args.sessions),
                },
            });
            let consumer = &consumer;
            async move {
                let reply = consumer
                    .call(
                        subc_protocol::RouteTarget::ManagementSurface {
                            module_id: crate::MODULE_ID.into(),
                        },
                        subc_protocol::BindIdentity::new(SUBCOMMAND, ""),
                        serde_json::to_vec(&body).expect("a request encodes"),
                        subc_client_rs::CallOptions {
                            timeout: CALL_TIMEOUT,
                            ..subc_client_rs::CallOptions::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let reply: serde_json::Value =
                    serde_json::from_slice(&reply).map_err(|error| error.to_string())?;
                reply
                    .get("result")
                    .cloned()
                    .ok_or_else(|| format!("the module answered {reply}"))
            }
        };
        // What the module would rebuild comes first, before anything is written.
        let plan = match call(true).await {
            Ok(plan) => plan,
            Err(error) => {
                errln!("restore-agents: {error}");
                return 2;
            }
        };
        let report = serde_json::json!({"plan": plan});
        if let Err(error) = write_all(format!("{report}\n").as_bytes()) {
            errln!("{SUBCOMMAND}: couldn't write the plan; no rebuild was requested: {error}");
            return 2;
        }
        let rebuilds = plan["sessions"]
            .as_array()
            .is_some_and(|sessions| sessions.iter().any(|entry| entry["action"] == "rebuild"));
        let (result, written) = if args.dry_run || !rebuilds {
            (plan, Ok(()))
        } else {
            match call(false).await {
                Ok(result) => {
                    let report = serde_json::json!({"restored": result});
                    (result, write_all(format!("{report}\n").as_bytes()))
                }
                Err(error) => {
                    errln!("restore-agents: {error}");
                    return 2;
                }
            }
        };
        let refused = result["sessions"]
            .as_array()
            .is_some_and(|sessions| sessions.iter().any(|entry| entry.get("refused").is_some()));
        if let Err(error) = written {
            errln!("{SUBCOMMAND}: the rebuild request finished, but couldn't write its result: {error}");
            return if refused { 1 } else { 2 };
        }
        i32::from(refused)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn the_command_takes_a_connection_sessions_and_a_dry_run_only() {
        assert_eq!(
            parse(args(&[
                "--connection",
                "c.json",
                "--session",
                "a",
                "--session",
                "b",
                "--dry-run"
            ]))
            .unwrap(),
            Args {
                connection: "c.json".into(),
                sessions: vec!["a".into(), "b".into()],
                dry_run: true
            }
        );
        assert_eq!(
            parse(args(&["--connection", "c.json"])).unwrap(),
            Args {
                connection: "c.json".into(),
                sessions: vec![],
                dry_run: false
            }
        );
        for refused in [
            vec![],
            vec!["--dry-run"],
            vec!["--connection"],
            vec!["--connection", "--dry-run"],
            vec!["--connection", "a", "--connection", "b"],
            vec!["--connection", "a", "--session"],
            vec!["--connection", "a", "--apply"],
        ] {
            assert!(parse(args(&refused)).is_err(), "{refused:?}");
        }
    }
}
