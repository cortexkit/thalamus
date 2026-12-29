//! Operator client for the running module's harness-move management operations.

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::runner::harness_move::{ABORT, RESET_DESTINATION, TRANSLATE};

pub const SUBCOMMAND: &str = "harness-move";

const USAGE: &str = "ck-thalamus-harness harness-move translate --subc <connection-file> --session-ref <ref> --to claude-code|opencode2 --model <[provider/]id> [--session-name <name>] [--through-mid <mid>] [--dry-run]\n\
    ck-thalamus-harness harness-move abort --subc <connection-file> --session-ref <ref>\n\
    ck-thalamus-harness harness-move reset-destination --subc <connection-file> --session-ref <ref> --source-ref <ref>";

// Translations, like restores, may read a long history before answering.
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
        Some("translate") => (TRANSLATE, "translate"),
        Some("abort") => (ABORT, "abort"),
        Some("reset-destination") => (RESET_DESTINATION, "reset-destination"),
        _ => {
            let received = first
                .as_ref()
                .map(|arg| arg.to_string_lossy().into_owned())
                .unwrap_or_default();
            if received.is_empty() {
                return Err(format!(
                    "expected translate, abort or reset-destination\n{USAGE}\n{}",
                    crate::cli::try_help(SUBCOMMAND)
                ));
            } else {
                return Err(format!(
                    "unknown action {received}: expected translate, abort or reset-destination\n{USAGE}\n{}",
                    crate::cli::try_help(SUBCOMMAND)
                ));
            }
        }
    };
    let try_here = || crate::cli::try_subcommand(SUBCOMMAND, sub);
    let translate = method == TRANSLATE;
    let (mut connection, mut session_ref, mut to, mut model, mut through_mid) =
        (None, None, None, None, None);
    let mut session_name = None;
    let mut source_ref = None;
    let mut dry_run = false;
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
            "--to" if translate && to.is_none() => to = Some(text()?),
            "--model" if translate && model.is_none() => model = Some(text()?),
            "--session-name" if translate && session_name.is_none() => session_name = Some(text()?),
            _ if translate && session_name.is_none() && flag.starts_with("--session-name=") => {
                session_name = Some(
                    arg.to_str().ok_or("--session-name needs a UTF-8 value")?
                        ["--session-name=".len()..]
                        .to_owned(),
                );
            }
            "--through-mid" if translate && through_mid.is_none() => through_mid = Some(text()?),
            "--dry-run" if translate && !dry_run => dry_run = true,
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
    let body = if translate {
        let to = to.ok_or(format!(
            "--to claude-code|opencode2 is required\n{}",
            try_here()
        ))?;
        if !matches!(to.as_str(), "claude-code" | "opencode2") {
            return Err(format!(
                "--to must be claude-code or opencode2\n{}",
                try_here()
            ));
        }
        let model = model.ok_or(format!(
            "--model <[provider/]id> is required\n{}",
            try_here()
        ))?;
        let (provider, id) = model.split_once('/').unwrap_or(("anthropic", &model));
        if provider.is_empty() || id.is_empty() {
            return Err(format!(
                "--model must name a model id and, if qualified, a provider\n{}",
                try_here()
            ));
        }
        let mut params = json!({
            "session_ref": session_ref,
            "to": to,
            "model": {"provider": provider, "model": id},
        });
        if let Some(name) = session_name {
            params["session_name"] = json!(name);
        }
        if let Some(mid) = through_mid {
            params["through_mid"] = json!(mid);
        } else if !dry_run {
            return Err(format!(
                "--through-mid <mid> from wrap-up is required for a real move\n{}",
                try_here()
            ));
        }
        if dry_run {
            params["dry_run"] = json!(true);
        }
        json!({"method": TRANSLATE, "params": params})
    } else if method == RESET_DESTINATION {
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
    fn real_requests_encode_the_forward_and_reverse_move_params() {
        for (reference, harness, model_flag, provider, model, mid, session_name) in [
            (
                "8a1f1a2e8c8df279254f201b224c6c45",
                "claude-code",
                "claude-haiku-5-5",
                "anthropic",
                "claude-haiku-5-5",
                "msg_19e7044881a000urce0000000026",
                Some("ses_1234567890abcdef1234567890abcdef"),
            ),
            (
                "3aa609f3ac1432148c52a5c695c991b4",
                "opencode2",
                "probe/probe",
                "probe",
                "probe",
                "msg_standin_0001",
                None,
            ),
        ] {
            let mut command = format!(
                "translate --subc test.json --session-ref {reference} --to {harness} \
                 --model {model_flag} --through-mid {mid}"
            );
            let mut expected = json!({"method": "harness_move.translate", "params": {
                "session_ref": reference, "to": harness, "through_mid": mid,
                "model": {"provider": provider, "model": model},
            }});
            if let Some(name) = session_name {
                command.push_str(&format!(" --session-name {name}"));
                expected["params"]["session_name"] = json!(name);
            }
            let translate = parse(args(&command)).unwrap();
            assert_eq!(translate.connection, PathBuf::from("test.json"));
            assert_eq!(translate.body, expected);
            let abort = parse(args(&format!(
                "abort --session-ref {reference} --subc test.json"
            )))
            .unwrap();
            assert_eq!(
                abort.body,
                json!({"method": "harness_move.abort", "params": {"session_ref": reference}})
            );
        }
    }

    #[test]
    fn only_dry_run_can_omit_the_wrapup_mid() {
        let translate =
            "translate --subc test.json --session-ref ref --to opencode2 --model anthropic/opus";
        assert!(parse(args(translate))
            .unwrap_err()
            .contains("--through-mid"));
        assert_eq!(
            parse(args(&format!("{translate} --dry-run"))).unwrap().body,
            json!({"method": "harness_move.translate", "params": {
                "session_ref": "ref", "to": "opencode2", "dry_run": true,
                "model": {"provider": "anthropic", "model": "opus"},
            }})
        );
        assert_eq!(
            parse(args(&format!("{translate} --dry-run --through-mid m1")))
                .unwrap()
                .body["params"]["through_mid"],
            "m1"
        );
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
