//! The signed-tool-change fixture (llm-runner §11.1.1, the kit's `signed_tool_*` cases) on
//! OpenCode 2: an isolated live session on a Claude Opus 5.5 script, which binds signed
//! reasoning to the request prefix, whose first answer is signed reasoning and text, each
//! with a marker of its own. A real `session.refresh` then edits a tool's description
//! (`Edit`) or only reverses the plan's two tools (`Reorder`), and the first request of
//! the next run is captured. Bodies are read as the scripted model received them.
use super::*;
use cortexkit_role_llm_runner_conformance::{
    LlmRunnerSubject, Reply, RunnerRoute, Script, ScriptedPart, ScriptedTurn, SignedToolChange,
    SignedToolChangeObservation,
};

/// The plan's two tools, in the order the session starts with.
const TOOLS: [&str; 2] = ["signed_alpha", "signed_beta"];

async fn ask(route: &route::Route, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route
        .request(method, params)
        .await
        .map_err(|failure| error(failure.message))?
    {
        Reply::Response(body) => Ok(body),
        Reply::Error(body) => Err(error(format!("{method} refused: {body:?}"))),
    }
}

/// Send `fields` and wait for the run it starts to complete.
async fn turn(route: &route::Route, fields: Value) -> Result<(), HarnessError> {
    let sent = ask(route, "session.send", fields).await?;
    let run = sent["run_id"]
        .as_str()
        .ok_or_else(|| error(format!("the send started no run: {sent}")))?
        .to_owned();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let status = ask(route, "run.status", json!({"run_id": run})).await?;
        match status["state"].as_str() {
            Some("completed") => return Ok(()),
            Some("pending" | "active") if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            _ => return Err(error(format!("the turn didn't complete: {status}"))),
        }
    }
}

/// The subject's plan offering [`TOOLS`] in the order `tools` names them, the first with
/// `description` when one is named. The plan's composition lists them in [`TOOLS`]'
/// order whatever the offer's order: the runner refuses a refresh that reorders it.
fn plan_offering(subject: &Subject, tools: &[&str], description: Option<&str>) -> Value {
    let mut plan = subject.plan();
    plan["tool_items"][0]["params"]["tool_names"] = json!(tools);
    if let Some(description) = description {
        plan["tool_items"][0]["params"]["tool_description"] = json!(description);
    }
    plan["composition"]["providers"][0]["tools"] = TOOLS
        .iter()
        .map(|name| json!({"name": name, "capabilities": []}))
        .collect();
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// The first request the scripted model received for `model` holding `text`, as received.
fn first_holding(subject: &Subject, model: &str, text: &str) -> Result<Vec<u8>, HarnessError> {
    subject
        .model
        .shared
        .0
        .lock()
        .unwrap()
        .raw
        .iter()
        .filter(|request| request.model == model)
        .find(|request| {
            request
                .body
                .windows(text.len())
                .any(|window| window == text.as_bytes())
        })
        .map(|request| request.body.clone())
        .ok_or_else(|| error(format!("no model request holds {text:?}")))
}

pub(super) async fn observe(
    subject: &Subject,
    session: &str,
    change: SignedToolChange,
) -> Result<SignedToolChangeObservation, HarnessError> {
    // Markers unique to this case, in letters, digits and `_` only.
    let marker: String = session
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect();
    let reasoning = format!("SIGNED_TEXT_{marker}");
    // The scripted model signs `SIGNED_<rest>` with `SIGNATURE_<rest>` (`model::signature_of`).
    let signature = format!("SIGNATURE_TEXT_{marker}");
    let ordinary = format!("ORDINARY_{marker}");
    model::install(
        &subject.model.shared,
        session,
        Script {
            turns: vec![
                ScriptedTurn::new(vec![
                    ScriptedPart::Reasoning(reasoning.clone()),
                    ScriptedPart::Text(ordinary.clone()),
                ]),
                ScriptedTurn::new(vec![ScriptedPart::Text("second answer".into())]),
                ScriptedTurn::new(vec![ScriptedPart::Text("third answer".into())]),
            ],
        },
    );
    let model = subject.model(session);
    let root = tempfile::tempdir().map_err(error)?;
    let instance = subject.launch(root.path()).await?;
    let owner = subject
        .bound(&instance, session, &subject.owner_stamp())
        .await?;

    let mut first = Value::Object(subject.send_fields(session, true));
    first["plan"] = plan_offering(subject, &TOOLS, None);
    first["send_id"] = json!("signed-first");
    first["prompt"] = json!("signed first turn");
    turn(&owner, first).await?;
    turn(
        &owner,
        json!({"send_id": "signed-second", "prompt": "signed second turn"}),
    )
    .await?;
    let before = first_holding(subject, &model, "signed second turn")?;

    let changed = match change {
        SignedToolChange::Edit => plan_offering(subject, &TOOLS, Some("signed_alpha, edited")),
        _ => plan_offering(subject, &[TOOLS[1], TOOLS[0]], None),
    };
    ask(
        &owner,
        "session.refresh",
        json!({"plan": changed, "policy": "immediately", "generation": 1}),
    )
    .await?;
    turn(
        &owner,
        json!({"send_id": "signed-third", "prompt": "signed third turn"}),
    )
    .await?;
    let after = first_holding(subject, &model, "signed third turn")?;
    drop(owner);
    drop(instance);

    let mut observation = SignedToolChangeObservation::default();
    observation.before = before;
    observation.after = after;
    observation.signed_markers = vec![reasoning, signature];
    observation.unsigned_marker = ordinary;
    Ok(observation)
}
