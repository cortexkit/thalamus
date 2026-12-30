use crate::runner::{test_fakes::FakeProvider, Runner, Subscription};
use serde_json::{json, Value};
use std::{fs, path::PathBuf, time::Duration};

const PROVIDER: &str = "prefrontal-core";
pub(crate) const CLOSING_TEXT: &str = "Done.";

pub(crate) async fn native_turn_over(runner: &Runner, binding: &crate::runner::Binding) {
    use crate::runner::host::HostState;
    let reference = binding.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    let host = runner.host_for(&session).unwrap();
    let native = session.host.as_ref().unwrap();
    let (state, _) = host.state(&session.key, &native.id).await.unwrap();
    assert!(
        matches!(state, HostState::Idle | HostState::Ended),
        "{state:?}"
    );
}

/// With block order undeclared, display facts may describe the parts but may not
/// add orders or change the ordinary transcript.
pub(crate) fn check_off_switch_read(plain: &Value, facts: &Value) {
    let plain = plain["messages"].as_array().unwrap();
    let facts = facts["messages"].as_array().unwrap();
    assert_eq!(facts.len(), plain.len());
    for (with, without) in facts.iter().zip(plain) {
        assert_eq!(with["mid"], without["mid"]);
        assert_eq!(with["message"], without["message"]);
        assert!(with.get("part_orders").is_none(), "{with}");
    }
}

pub(crate) fn input() -> Value {
    json!({"text": "The build passed.", "reply_to": "handoff_1"})
}

pub(crate) fn plan(provider: &FakeProvider) -> Value {
    let tool = (PROVIDER.into(), "say".into());
    provider.tool_schemas.lock().unwrap().insert(
        tool.clone(),
        json!({"type": "object", "properties": {"text": {"type": "string"},
            "reply_to": {"type": "string"}}, "required": ["text"]}),
    );
    provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(tool, json!({"content": [{"type": "text", "text": "sent"}]}));
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    for list in ["tool_items", "system_text_items"] {
        plan[list]
            .as_array_mut()
            .unwrap()
            .retain(|item| item["provider"] == PROVIDER);
    }
    plan["composition"]["providers"] = json!([{"provider": PROVIDER,
        "tools": [{"name": "say", "capabilities": ["prefrontal-core:say/v1"]}]}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

pub(crate) fn answer_check(plan: &mut Value, tool: &str, text: &str) {
    plan["senders"] = json!([{"module":"prefrontal-core","person":true,"idle_start":true}]);
    plan["answer_check"] = json!({"tool":tool,"text":text});
}

pub(crate) async fn through_run_end(runner: &Runner, mut live: Subscription) -> Vec<Value> {
    let mut frames = Vec::new();
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            for frame in runner.next_events(&mut live).await.unwrap() {
                let ended = frame["event"]["type"] == "run_finished";
                frames.push(frame);
                if ended {
                    return;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the live subscription did not finish: {frames:#?}"));
    frames
}

pub(crate) struct LiveCall<'a> {
    pub(crate) started: &'a Value,
    finished: &'a Value,
    frames: &'a [Value],
}

impl<'a> LiveCall<'a> {
    pub(crate) fn check(frames: &'a [Value]) -> Self {
        let run = frames
            .iter()
            .find(|frame| frame["event"]["type"] == "run_started")
            .and_then(|frame| frame["event"]["run_id"].as_str())
            .unwrap_or_else(|| panic!("no live run start: {frames:#?}"));
        assert_eq!(frames.last().unwrap()["event"]["run_id"], run);
        let mut calls = frames
            .iter()
            .enumerate()
            .filter(|(_, frame)| frame["event"]["type"] == "tool_started");
        let (start, started) = calls
            .next()
            .unwrap_or_else(|| panic!("no live tool start: {frames:#?}"));
        assert!(
            calls.next().is_none(),
            "more than one live tool start: {frames:#?}"
        );
        let started = &started["event"];
        assert_eq!(started["name"], "say", "{started}");
        assert_eq!(
            serde_json::from_str::<Value>(started["arguments"].as_str().unwrap()).unwrap(),
            input()
        );
        assert!(started["mid"].is_string(), "{started}");
        let id = started["tool_call_id"]
            .as_str()
            .expect("the live tool call id");
        assert!(
            started["call_key"]
                .as_str()
                .is_some_and(|key| !key.is_empty()),
            "{started}"
        );
        let mut finishes = frames
            .iter()
            .enumerate()
            .filter(|(_, frame)| frame["event"]["type"] == "tool_finished");
        let (finish, finished) = finishes
            .next()
            .unwrap_or_else(|| panic!("no live tool finish: {frames:#?}"));
        assert!(finishes.next().is_none() && start < finish, "{frames:#?}");
        let finished = &finished["event"];
        for key in ["tool_call_id", "call_key"] {
            assert_eq!(finished[key], started[key], "{finished}");
        }
        assert_eq!(finished["outcome"], "ok", "{finished}");
        let first = frames[..start]
            .iter()
            .position(|frame| frame["event"]["tool_call_id"] == id)
            .unwrap_or(start);
        Self {
            started,
            finished,
            frames: &frames[first..],
        }
    }

    /// Keep the subscriber's frame envelopes and the full `session.read` reply.
    pub(crate) fn record(&self, host: &str, read: &Value) {
        let Some(dir) = std::env::var_os("THALAMUS_SAY_LIVE_SAMPLES") else {
            return;
        };
        let dir = PathBuf::from(dir).join(host);
        fs::create_dir_all(&dir).unwrap();
        let user = std::env::var("USER").ok();
        let login = std::env::var("LOGNAME").ok();
        let hostname = std::env::var("HOSTNAME").ok();
        let kernel_host = fs::read_to_string("/etc/hostname").ok();
        let private = [&user, &login, &hostname, &kernel_host]
            .into_iter()
            .filter_map(|value| value.as_deref().map(str::trim))
            .filter(|value| !value.is_empty())
            .collect::<Vec<_>>();
        let mut frames = String::new();
        for frame in self.frames {
            frames.push_str(&scrub(frame.clone(), &private).to_string());
            frames.push('\n');
        }
        let page = serde_json::to_string_pretty(&scrub(read.clone(), &private)).unwrap();
        fs::write(dir.join("live.jsonl"), frames).unwrap();
        fs::write(dir.join("session-read.json"), page + "\n").unwrap();
    }

    pub(crate) fn check_output_bytes(&self) {
        assert_eq!(
            self.finished["output_bytes"], 4,
            "`sent` is four bytes: {}",
            self.finished
        );
    }
}

pub(crate) fn check_closing(messages: &[Value]) {
    let closes = messages.iter().any(|entry| {
        entry["role"] == "assistant"
            && entry["message"]["content"].as_array().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|part| part["type"] == "text" && part["text"] == CLOSING_TEXT)
            })
    });
    assert!(
        closes,
        "no closing assistant text after the result: {messages:#?}"
    );
}

fn scrub(value: Value, private: &[&str]) -> Value {
    match value {
        Value::Array(items) => {
            Value::Array(items.into_iter().map(|item| scrub(item, private)).collect())
        }
        Value::Object(items) => Value::Object(
            items
                .into_iter()
                .map(|(key, value)| (key, scrub(value, private)))
                .collect(),
        ),
        Value::String(mut text) => {
            let paths: Vec<_> = text
                .split(|ch: char| ch.is_whitespace() || "\"'\\,()[]{}<>".contains(ch))
                .filter(|token| {
                    [
                        "/Users/",
                        "/home/",
                        "/motor-home/",
                        "/var/folders/",
                        "/tmp/",
                    ]
                    .iter()
                    .any(|root| token.contains(root))
                })
                .map(str::to_owned)
                .collect();
            for path in paths {
                text = text.replace(&path, "<redacted-path>");
            }
            let secrets: Vec<_> = text
                .split(|ch: char| !ch.is_ascii_alphanumeric() && !"._%+-@".contains(ch))
                .filter(|token| {
                    private.iter().any(|name| token.eq_ignore_ascii_case(name))
                        || token.split_once('@').is_some_and(|(local, domain)| {
                            !local.is_empty() && domain.trim_end_matches('.').contains('.')
                        })
                })
                .map(str::to_owned)
                .collect();
            for secret in secrets {
                text = text.replace(&secret, "<redacted>");
            }
            Value::String(text)
        }
        other => other,
    }
}
