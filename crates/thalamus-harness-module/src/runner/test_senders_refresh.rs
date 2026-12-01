use super::{Binding, Refusal, Runner};
use cortexkit_role_llm_runner::delivery_order::{template_digest, PlanSender, Template};
use serde_json::{json, Value};

pub(crate) const SENDER: &str = "notifier";
pub(crate) const SECOND: &str = "Sender refresh second turn.";
pub(crate) const THIRD: &str = "Sender refresh third turn.";
pub(crate) const RENDERED: &str = "New sender template 3.";

fn template(new: bool) -> Template {
    let (id, text) = if new {
        ("new-note", "New sender template {n}.")
    } else {
        ("old-note", "Old sender template {n}.")
    };
    serde_json::from_value(json!({"id": id, "text": text,
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
    .unwrap()
}

pub(crate) fn with_sender(mut plan: Value, new: bool) -> Value {
    plan["senders"] = json!([PlanSender::new(SENDER)
        .with_idle_start()
        .with_templates(vec![template(new)])]);
    plan
}

pub(crate) fn template_send(new: bool) -> Value {
    let template = template(new);
    json!({"send_id": template.id, "delivery": ["idle_start"],
        "template": {"id": template.id, "digest": template_digest(&template), "slots": {"n": 3}}})
}

pub(crate) async fn assert_old_template_refused(runner: &Runner, sender: &Binding) {
    let body = json!({"method": "session.send", "params": template_send(false)}).to_string();
    let refusal: Refusal = Box::pin(runner.dispatch(sender, body.as_bytes()))
        .await
        .expect_err("the refresh did not retire the old template id");
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail.unwrap()["field"], "template");
}

pub(crate) fn assert_signed_request(body: &[u8], prompt: &str) {
    let request: Value = serde_json::from_slice(body).unwrap();
    let messages = request["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "user", "{last}");
    assert!(last["content"].to_string().contains(prompt), "{last}");
    assert!(
        messages.iter().any(|message| {
            message["role"] == "assistant"
                && message["content"].as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        block["type"] == "thinking"
                            && block["thinking"] == "Thought SENDERS"
                            && block["signature"] == "SIG_SENDERS"
                    })
                })
        }),
        "missing signed thinking block in the request for {prompt}: {}",
        String::from_utf8_lossy(body)
    );
}

pub(crate) fn assert_same_request(control: &[u8], refreshed: &[u8], prompt: &str) {
    if control != refreshed {
        let offset = control
            .iter()
            .zip(refreshed)
            .position(|(a, b)| a != b)
            .unwrap_or_else(|| control.len().min(refreshed.len()));
        let window = |body: &[u8]| {
            String::from_utf8_lossy(&body[offset.saturating_sub(40)..body.len().min(offset + 120)])
                .into_owned()
        };
        panic!("the request for {prompt} differs at byte {offset} (control length {}, refreshed length {}):\ncontrol: {}\nrefreshed: {}",
            control.len(), refreshed.len(), window(control), window(refreshed));
    }
}

pub(crate) fn assert_no_note_or_floor(
    runner: &Runner,
    store: &cortexkit_store::SqliteStore,
    binding: &Binding,
    generation: u64,
) {
    let reference = binding.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, generation);
    assert!(
        session.change.pending.is_none(),
        "the change is still pending"
    );
    assert!(
        session.change.notes.is_empty(),
        "a plan note is still placed"
    );
    // Applying a change clears placed notes. The event log also catches a note that
    // was written and later cleared before the run ended.
    let note_written: bool = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_event WHERE session_ref=?1
                AND json_extract(event,'$.event')='plan_note_delivered')",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(!note_written, "a plan note was written");
    assert!(
        !session.change.ride_due,
        "a model surface change is waiting to ride"
    );
    assert_eq!(
        runner.stored_floor(&reference),
        None,
        "the signed floor moved"
    );
}
