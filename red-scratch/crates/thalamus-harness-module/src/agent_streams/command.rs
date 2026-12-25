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
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}");
            if !error.contains("Try '") {
                eprintln!("{}", crate::cli::try_help(SUBCOMMAND));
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
            eprintln!("restore-agents: {error}");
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
                eprintln!("restore-agents: daemon connect: {error}");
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
                eprintln!("restore-agents: {error}");
                return 2;
            }
        };
        println!("{}", serde_json::json!({"plan": plan}));
        let rebuilds = plan["sessions"]
            .as_array()
            .is_some_and(|sessions| sessions.iter().any(|entry| entry["action"] == "rebuild"));
        let result = if args.dry_run || !rebuilds {
            plan
        } else {
            match call(false).await {
                Ok(result) => {
                    println!("{}", serde_json::json!({"restored": result}));
                    result
                }
                Err(error) => {
                    eprintln!("restore-agents: {error}");
                    return 2;
                }
            }
        };
        let refused = result["sessions"]
            .as_array()
            .is_some_and(|sessions| sessions.iter().any(|entry| entry.get("refused").is_some()));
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
