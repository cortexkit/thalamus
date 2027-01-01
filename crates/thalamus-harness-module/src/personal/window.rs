//! What the windows of a person's app ask: how a chat stands, and the commands that the person
//! gives there. Magic Context answers both; the module only tells it which chat is meant.
use super::scopes::Scope;
use crate::runner::Refusal;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

pub(crate) const STATUS: &str = "personal.status";
pub(crate) const PREVIEW: &str = "personal.command_preview";
pub(crate) const RUN: &str = "personal.command_run";

// Each a little shorter than the plugin waits, so that it still hears why there's no answer.
const STATUS_WAIT: Duration = Duration::from_millis(1_200);
const PREVIEW_WAIT: Duration = Duration::from_secs(9);
const RUN_WAIT: Duration = Duration::from_secs(18);

const CHAT_COMMANDS: [&str; 2] = ["flush", "wrapup"];
const PROJECT_COMMANDS: [&str; 2] = ["dreamer_run_now", "dreamer_run_all"];

/// Why another part of CortexKit gave no answer.
pub(super) enum Fault {
    /// It isn't installed or doesn't run, and got nothing.
    Away,
    /// It may have got the request.
    Lost,
    Refused(Box<ErrorBody>),
}

/// `scope` is the chat's own one, which lives while the app has the chat open. `compacts` says
/// whether the app compacts the chat by itself, as far as it is known.
pub(super) async fn answer(
    connection_file: &Path,
    harness: &str,
    scope: Option<Scope>,
    compacts: Option<bool>,
    method: &str,
    params: &Value,
) -> Result<Value, Refusal> {
    let Some(scope) = scope else {
        return match method {
            STATUS => Ok(no_status("not_started")),
            _ => Err(Refusal::new(
                "not_started",
                "Send a message in this chat first. Then try again.",
                None,
            )),
        };
    };
    let (body, wait) = match method {
        STATUS => (json!({"method": "chat.status", "params": {}}), STATUS_WAIT),
        PREVIEW => (command(harness, &scope, params, false)?, PREVIEW_WAIT),
        _ => (command(harness, &scope, params, true)?, RUN_WAIT),
    };
    let answer = if scope.magic_context {
        let module = super::plan::MAGIC_CONTEXT;
        ask(connection_file, harness, &scope, (module, &[]), body, wait).await
    } else {
        Err(Fault::Away)
    };
    match method {
        STATUS => {
            let mut status = status(answer);
            if let Some(compacts) = compacts {
                status["app_compacts"] = json!(compacts);
            }
            Ok(status)
        }
        _ => answer.map_err(refusal),
    }
}

/// Ask `module` about the chat of `scope`, on a route that declares `words`.
pub(super) async fn ask(
    connection_file: &Path,
    harness: &str,
    scope: &Scope,
    (module, words): (&str, &[&str]),
    body: Value,
    wait: Duration,
) -> Result<Value, Fault> {
    let by = tokio::time::Instant::now() + wait;
    let consumer = SubcConsumer::connect(connection_file, Default::default());
    let consumer = tokio::time::timeout_at(by, consumer)
        .await
        .map_err(|_| Fault::Away)?
        .map_err(|_| Fault::Away)?;
    let left = by.saturating_duration_since(tokio::time::Instant::now());
    let mut options = CallOptions {
        scope: Some(scope.route_scope().selector()),
        timeout: left,
        // The dialog asks again in two seconds; a person who gave a command waits a little.
        route_retry_deadline: left / 2,
        ..Default::default()
    };
    for word in words {
        options = options
            .with_consumer_capability(*word)
            .expect("a static capability");
    }
    let target = RouteTarget::ManagementSurface {
        module_id: module.into(),
    };
    let identity = BindIdentity::new(harness, scope.session.as_str());
    let answer = consumer
        .call(target, identity, body.to_string().into_bytes(), options)
        .await;
    match answer {
        Ok(body) => read(&body),
        Err(error)
            if error.route_open_refusal().is_some() || error.never_forwarded() == Some(true) =>
        {
            Err(Fault::Away)
        }
        Err(CallError::Module(body)) => Err(Fault::Refused(Box::new(body))),
        Err(_) => Err(Fault::Lost),
    }
}

fn read(body: &[u8]) -> Result<Value, Fault> {
    let mut body: Value = serde_json::from_slice(body).map_err(|_| Fault::Lost)?;
    match body.get_mut("error").map(Value::take) {
        Some(error) => Err(serde_json::from_value(error)
            .map_or(Fault::Lost, |error| Fault::Refused(Box::new(error)))),
        None => Ok(body.get_mut("result").map(Value::take).unwrap_or(body)),
    }
}

fn no_status(reason: &str) -> Value {
    json!({"status": null, "reason": reason, "notices": []})
}

fn status(answer: Result<Value, Fault>) -> Value {
    match answer {
        Ok(status) => json!({"status": status, "notices": []}),
        Err(Fault::Away) => no_status("no_memory"),
        Err(Fault::Lost) => no_status("unavailable"),
        Err(Fault::Refused(error)) => no_status(&error.code),
    }
}

fn refusal(fault: Fault) -> Refusal {
    match fault {
        Fault::Away => Refusal::new(
            "no_memory",
            "Context and Memory Manager isn't installed or isn't running.",
            None,
        ),
        Fault::Lost => Refusal::new(
            "outcome_unknown",
            "Context and Memory Manager didn't answer in time.",
            None,
        ),
        Fault::Refused(error) => Refusal::new(&error.code, &error.message, error.detail),
    }
}

/// The request of the shared contract `user-commands/v1` for what the person asked.
fn command(harness: &str, scope: &Scope, params: &Value, run: bool) -> Result<Value, Refusal> {
    let text = |field: &str| {
        params[field]
            .as_str()
            .filter(|text| !text.is_empty())
            .ok_or_else(|| Refusal::invalid(field))
    };
    let id = text("command")?;
    let subject = if CHAT_COMMANDS.contains(&id) {
        json!({"kind": "session", "session": {
            "runner": crate::MODULE_ID, "harness": harness, "session": scope.session,
        }})
    } else if PROJECT_COMMANDS.contains(&id) {
        let project = scope.project_id.as_deref().ok_or_else(|| {
            Refusal::new(
                "no_project",
                "This folder isn't a project, so it has no nightly work.",
                None,
            )
        })?;
        json!({"kind": "project", "project_id": project})
    } else {
        return Err(Refusal::invalid("command"));
    };
    let args = match &params["args"] {
        Value::Null => json!({}),
        args if args.is_object() => args.clone(),
        _ => return Err(Refusal::invalid("args")),
    };
    let mut request = json!({
        "id": id, "subject": subject, "args": args,
        "caller": {"app": harness, "admission": "personal_app"},
    });
    if run {
        request["preview_version"] = json!(text("version")?);
        // Magic Context never runs one twice under the same id.
        request["request_id"] = json!(text("invocation_id")?);
    }
    let method = if run {
        "commands.run"
    } else {
        "commands.preview"
    };
    Ok(json!({"method": method, "params": request}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(project: Option<&str>) -> Scope {
        let mut scope = json!({
            "ref": "own-store-ses_1", "scope_epoch": 4, "workdir": "/place", "magic_context": true,
        });
        if let Some(project) = project {
            scope["project_id"] = json!(project);
        }
        serde_json::from_value(scope).unwrap()
    }

    #[test]
    fn a_command_names_its_chat_or_its_project() {
        let asked = json!({"command": "wrapup", "args": {"messages_to_keep": 40}});
        let caller = json!({"app": "opencode2", "admission": "personal_app"});
        assert_eq!(
            command("opencode2", &scope(None), &asked, false).unwrap(),
            json!({"method": "commands.preview", "params": {
                "id": "wrapup", "args": {"messages_to_keep": 40}, "caller": caller,
                "subject": {"kind": "session", "session": {
                    "runner": "thalamus-harness", "harness": "opencode2", "session": "own-store-ses_1",
                }},
            }})
        );
        let mut asked =
            json!({"command": "dreamer_run_all", "version": "v1", "invocation_id": "i-1"});
        assert_eq!(
            command("opencode2", &scope(Some("pj-1")), &asked, true).unwrap(),
            json!({"method": "commands.run", "params": {
                "id": "dreamer_run_all", "args": {}, "caller": caller,
                "subject": {"kind": "project", "project_id": "pj-1"},
                "preview_version": "v1", "request_id": "i-1",
            }})
        );
        let refused = command("opencode2", &scope(None), &asked, true).unwrap_err();
        assert_eq!(refused.code, "no_project");
        asked["invocation_id"] = Value::Null;
        assert!(command("opencode2", &scope(Some("pj-1")), &asked, true).is_err());
        // Everything else about memories is done elsewhere.
        for other in ["memory_delete", ""] {
            assert!(command("opencode2", &scope(None), &json!({"command": other}), false).is_err());
        }
    }

    #[tokio::test]
    async fn a_chat_without_cortexkit_or_without_its_memory_says_so() {
        let nowhere = Path::new("/nowhere/connection.json");
        let ask = |scope, method| async move {
            let flush = json!({"command": "flush"});
            answer(nowhere, "pi", scope, Some(false), method, &flush).await
        };
        let none = ask(None, STATUS).await.unwrap();
        assert_eq!(
            none,
            json!({"status": null, "reason": "not_started", "notices": []})
        );
        assert_eq!(ask(None, PREVIEW).await.unwrap_err().code, "not_started");
        let mut alone = scope(None);
        alone.magic_context = false;
        for scope in [alone, scope(None)] {
            let status = ask(Some(scope.clone()), STATUS).await.unwrap();
            assert_eq!(status["reason"], "no_memory");
            assert_eq!(status["app_compacts"], false);
            assert_eq!(
                ask(Some(scope), PREVIEW).await.unwrap_err().code,
                "no_memory"
            );
        }
    }

    #[test]
    fn a_refusal_keeps_its_code_and_a_lost_answer_is_no_refusal() {
        let refused = read(br#"{"error":{"code":"preview_stale","message":"Look again."}}"#);
        assert_eq!(refused.map_err(refusal).unwrap_err().code, "preview_stale");
        let answer = read(br#"{"result":{"outcome":"started"}}"#);
        assert_eq!(
            answer.map_err(refusal).unwrap(),
            json!({"outcome": "started"})
        );
        let lost = read(b"no JSON");
        assert_eq!(lost.map_err(refusal).unwrap_err().code, "outcome_unknown");
    }
}
