//! Operator client for the running module's harness-move management operations.

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::runner::harness_move::{ABORT, RESET_DESTINATION};

pub const SUBCOMMAND: &str = "harness-move";

const USAGE: &str = "ck-thalamus-harness harness-move abort --subc <connection-file> --session-ref <ref>\n\
    ck-thalamus-harness harness-move reset-destination --subc <connection-file> --session-ref <ref> --source-ref <ref>";

const CALL_TIMEOUT: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, PartialEq)]
struct Args {
    connection: PathBuf,
    body: Value,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut args = args.into_iter();
    let first = args.next();
    let (method, sub) = match first.as_deref().and_then(|action| action.to_str()) {
        Some("abort") => (ABORT, "abort"),
        Some("reset-destination") => (RESET_DESTINATION, "reset-destination"),
        _ => {
            let received = first
                .as_ref()
                .map(|arg| arg.to_string_lossy().into_owned())
                .unwrap_or_default();
            if received.is_empty() {
                return Err(format!(
                    "expected abort or reset-destination\n{USAGE}\n{}",
                    crate::cli::try_help(SUBCOMMAND)
                ));
            } else {
                return Err(format!(
                    "unknown action {received}: expected abort or reset-destination\n{USAGE}\n{}",
                    crate::cli::try_help(SUBCOMMAND)
                ));
            }
        }
    };
    let try_here = || crate::cli::try_subcommand(SUBCOMMAND, sub);
    let (mut connection, mut session_ref) = (None, None);
    let mut source_ref = None;
    while let Some(arg) = args.next() {
        let flag = arg.to_string_lossy();
        let mut value = || {
            args.next()
                .filter(|value| !value.is_empty() && !value.to_string_lossy().starts_with('-'))
                .ok_or_else(|| format!("{flag} needs a value\n{}", try_here()))
        };
        let mut text = || {
            value()?
                .into_string()
                .map_err(|_| format!("{flag} needs a UTF-8 value\n{}", try_here()))
        };
        match flag.as_ref() {
            "--subc" if connection.is_none() => connection = Some(PathBuf::from(value()?)),
            "--session-ref" if session_ref.is_none() => session_ref = Some(text()?),
            "--source-ref" if method == RESET_DESTINATION && source_ref.is_none() => {
                source_ref = Some(text()?)
            }
            _ => {
                return Err(format!(
                    "unexpected or duplicate argument: {flag}\n{}",
                    try_here()
                ))
            }
        }
    }
    let connection = connection.ok_or(format!(
        "--subc <connection-file> is required\n{}",
        try_here()
    ))?;
    let session_ref =
        session_ref.ok_or(format!("--session-ref <ref> is required\n{}", try_here()))?;
    let body = if method == RESET_DESTINATION {
        let source_ref =
            source_ref.ok_or(format!("--source-ref <ref> is required\n{}", try_here()))?;
        json!({"method": RESET_DESTINATION, "params": {
            "session_ref": session_ref, "source_ref": source_ref,
        }})
    } else {
        json!({"method": ABORT, "params": {"session_ref": session_ref}})
    };
    Ok(Args { connection, body })
}

async fn request(args: Args) -> Result<Result<Vec<u8>, CallError>, String> {
    let consumer = SubcConsumer::connect(&args.connection, ConsumerOptions::default())
        .await
        .map_err(|error| format!("daemon connect: {error}"))?;
    let body = serde_json::to_vec(&args.body).expect("a request encodes");
    Ok(consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: crate::MODULE_ID.into(),
            },
            BindIdentity::new(SUBCOMMAND, ""),
            body,
            CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            },
        )
        .await)
}

fn print_reply(reply: Result<Vec<u8>, CallError>, mut out: impl Write) -> Result<i32, String> {
    let (body, status) = match reply {
        Ok(body) => (body, 0),
        Err(CallError::Module(body)) => (serde_json::to_vec(&body).map_err(|e| e.to_string())?, 1),
        Err(error) => return Err(error.to_string()),
    };
    let written = (|| {
        out.write_all(&body)?;
        if !body.ends_with(b"\n") {
            out.write_all(b"\n")?;
        }
        out.flush()
    })();
    if let Err(error) = written {
        if status == 0 {
            return Err(format!(
                "the request completed, but couldn't write its reply: {error}"
            ));
        }
        cortexkit_cli_output::errln!("{SUBCOMMAND}: the module refused the request and its reply couldn't be written: {error}");
    }
    Ok(status)
}

/// Print the module's JSON reply to stdout. Exit 1 for a refusal or 2 for a local error.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln};

    if let Some(first) = args.first().and_then(|arg| arg.to_str()) {
        if crate::cli::is_subcommand(SUBCOMMAND, first) && crate::cli::contains_help(&args[1..]) {
            if let Some(usage) = crate::cli::subcommand_usage(SUBCOMMAND, first) {
                outln!("{usage}");
                return 0;
            }
        }
    }
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|args| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        print_reply(runtime.block_on(request(args))?, io::stdout().lock())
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

    fn args(line: &str) -> Vec<OsString> {
        line.split_whitespace().map(OsString::from).collect()
    }

    #[test]
    fn abort_encodes_the_source_reference() {
        let parsed = parse(args("abort --session-ref source --subc test.json")).unwrap();
        assert_eq!(parsed.connection, PathBuf::from("test.json"));
        assert_eq!(
            parsed.body,
            json!({"method":"harness_move.abort", "params":{"session_ref":"source"}})
        );
    }

    #[test]
    fn translate_is_not_a_command() {
        let error = parse(args("translate --subc test.json --session-ref source --to claude-code --model opus --through-mid last")).unwrap_err();
        assert!(error.contains("unknown action translate: expected abort or reset-destination"));
    }
    #[test]
    fn reset_destination_requires_both_refs_and_encodes_management_request() {
        let command = "reset-destination --subc test.json --session-ref dest";
        let error = parse(args(command)).unwrap_err();
        assert!(error.contains("--source-ref <ref> is required"));
        assert!(error.contains("ck-thalamus-harness harness-move reset-destination --help"));
        assert_eq!(
            parse(args(&format!("{command} --source-ref source")))
                .unwrap()
                .body,
            json!({"method": "harness_move.reset_destination", "params": {
                "session_ref": "dest", "source_ref": "source",
            }})
        );
    }

    #[test]
    fn rejects_missing_unknown_duplicate_and_inapplicable_arguments() {
        for invalid in [
            "",
            "status --subc test.json",
            "abort --session-ref ref",
            "abort --subc test.json",
            "abort --subc test.json --session-ref ref --dry-run",
            "abort --subc test.json --session-ref ref --session-ref other",
            "abort --subc --session-ref ref",
            "abort --subc test.json --session-ref ref --source-ref other",
            "reset-destination --subc test.json --session-ref ref --source-ref a --source-ref b",
            "translate --subc test.json --session-ref ref --to opencode2 --dry-run",
            "translate --subc test.json --session-ref ref --to pi --model opus --dry-run",
            "translate --subc test.json --session-ref ref --to opencode2 --model /opus --dry-run",
        ] {
            assert!(parse(args(invalid)).is_err(), "{invalid}");
        }
    }

    #[test]
    fn writes_raw_success_and_preserves_every_refusal_field() {
        let success = b"{\n  \"result\": {\"aborted\":true}\n}\n";
        let mut out = Vec::new();
        assert_eq!(print_reply(Ok(success.to_vec()), &mut out).unwrap(), 0);
        assert_eq!(out, success);

        let refusal = json!({
            "code": "harness_move_newer_message",
            "message": "the fenced source's newest message is m0004",
            "detail": {"newest_mid": "m0004"},
        });
        let error = CallError::Module(serde_json::from_value(refusal.clone()).unwrap());
        out.clear();
        assert_eq!(print_reply(Err(error), &mut out).unwrap(), 1);
        assert_eq!(serde_json::from_slice::<Value>(&out).unwrap(), refusal);
    }
}
