use super::*;
use crate::neutral::provider::CallError;
use serde_json::json;
use std::sync::{Arc, Mutex};

/// What each stand-in provider answers, by module id: a wire answer, or none for a provider
/// that fails. Every request is recorded in the order it came, with its time budget.
#[derive(Default)]
struct Providers {
    answers: Vec<(&'static str, Option<Value>)>,
    asked: Arc<Mutex<Vec<(String, Value, Duration)>>>,
}

struct Provider {
    module: String,
    answer: Option<Value>,
    asked: Arc<Mutex<Vec<(String, Value, Duration)>>>,
}

#[async_trait::async_trait]
impl Route for Provider {
    async fn call(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, CallError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], "transform.hook");
        let request = request["params"].clone();
        let asked = (self.module.clone(), request, budget);
        self.asked.lock().unwrap().push(asked);
        match &self.answer {
            Some(answer) if answer == "never" => std::future::pending().await,
            Some(answer) => Ok(json!({"result": answer}).to_string().into_bytes()),
            None => Err(CallError::Failed("provider down".into())),
        }
    }
}

impl Providers {
    fn new(answers: &[(&'static str, Option<Value>)]) -> Self {
        Self {
            answers: answers.to_vec(),
            asked: Arc::default(),
        }
    }

    fn route(&self) -> impl Fn(&str) -> Option<Box<dyn Route>> + '_ {
        |module| {
            let (_, answer) = self.answers.iter().find(|(name, _)| *name == module)?;
            Some(Box::new(Provider {
                module: module.to_owned(),
                answer: answer.clone(),
                asked: self.asked.clone(),
            }))
        }
    }

    /// The module and phase of each request, with the arguments it carried.
    fn asked(&self) -> Vec<(String, String, Value)> {
        let asked = self.asked.lock().unwrap();
        asked
            .iter()
            .map(|(module, request, _)| {
                let phase = request["phase"].as_str().unwrap().to_owned();
                (module.clone(), phase, request["input"].clone())
            })
            .collect()
    }
}

fn item(module: &str, phase: &str, on_unavailable: &str) -> StepItem {
    serde_json::from_value(json!({
        "provider": module, "preset": "strict", "params": {"level": 2},
        "subscriptions": [{"hook": "pre_tool", "phase": phase, "ops": [],
            "on_unavailable": on_unavailable, "budget_ms": 1500}],
    }))
    .unwrap()
}

fn mutate(input: Value, note: Option<&str>) -> Option<Value> {
    let mut answer = json!({"answer": "mutate", "input": input});
    if let Some(note) = note {
        answer["note"] = json!(note);
    }
    Some(answer)
}

fn pass() -> Option<Value> {
    Some(json!({"answer": "pass"}))
}

/// A plan with `items` as the latest accepted one.
fn accepted(items: &[StepItem]) -> HookSet {
    HookSet {
        items: items.to_vec(),
        grants: Vec::new(),
    }
}

async fn run(items: &[StepItem], providers: &Providers, schema: Option<&Value>) -> Checked {
    let call = Asked {
        step_id: "msg_a",
        tool: "write",
        tool_call_id: "call_1",
        call_key: Some("msg_a/call_1"),
        schema,
    };
    let route = providers.route();
    let accepted = || Some(accepted(items));
    let hooks = Planned {
        items,
        plan_id: Some("plan-1"),
        accepted,
    };
    check(
        hooks,
        "ses_1",
        route,
        &Default::default(),
        call,
        json!({"path": "a"}),
    )
    .await
}

#[tokio::test]
async fn rewrites_run_first_each_on_the_last_ones_result_and_guards_see_the_final_arguments() {
    let providers = Providers::new(&[
        ("guard", pass()),
        ("first", mutate(json!({"path": "b"}), Some("moved"))),
        ("second", mutate(json!({"path": "c"}), None)),
        ("last-guard", pass()),
    ]);
    // The plan names a guard first. The phase decides before the plan's order does.
    let items = [
        item("guard", "validate", "refuse"),
        item("first", "mutate", "refuse"),
        item("second", "mutate", "refuse"),
        item("last-guard", "validate", "refuse"),
    ];
    let checked = run(&items, &providers, None).await;
    let asked = |module: &str, phase: &str, path: &str| {
        (module.to_owned(), phase.to_owned(), json!({"path": path}))
    };
    assert_eq!(
        providers.asked(),
        [
            asked("first", "mutate", "a"),
            asked("second", "mutate", "b"),
            asked("guard", "validate", "c"),
            asked("last-guard", "validate", "c"),
        ]
    );
    let change = |module: &str, note: Option<&str>| Change {
        module: module.into(),
        hook: "pre_tool".into(),
        phase: "mutate".into(),
        op: "mutate".into(),
        note: note.map(str::to_owned),
    };
    assert_eq!(
        checked,
        Checked::Send {
            input: json!({"path": "c"}),
            changes: vec![change("first", Some("moved")), change("second", None)],
        }
    );
    // The request names the call and the item. The route names the session.
    let (_, request, _) = providers.asked.lock().unwrap()[0].clone();
    assert_eq!(
        request,
        json!({"hook": "pre_tool", "preset": "strict", "params": {"level": 2},
            "step_id": "msg_a", "phase": "mutate", "tool": "write", "tool_call_id": "call_1",
            "call_key": "msg_a/call_1", "input": {"path": "a"}, "plan_id": "plan-1"})
    );
}

#[tokio::test]
async fn a_rewrite_that_no_longer_fits_the_schema_refuses_the_call_before_any_guard() {
    let schema = json!({"type": "object", "properties": {"path": {"type": "string"}},
        "required": ["path"], "additionalProperties": false});
    let items = [
        item("rewriter", "mutate", "pass"),
        item("guard", "validate", "refuse"),
    ];
    for input in [json!({"path": 7}), json!({"file": "a"}), json!("a")] {
        let providers = Providers::new(&[("rewriter", mutate(input, None)), ("guard", pass())]);
        let Checked::Refuse { reason, text, .. } = run(&items, &providers, Some(&schema)).await
        else {
            panic!("the call would be sent");
        };
        assert_eq!(reason, INVALID_ARGUMENTS);
        assert!(
            text.contains("rewriter") && text.ends_with("the tool was not executed"),
            "{text}"
        );
        assert_eq!(providers.asked().len(), 1, "no guard is asked");
    }
    // What the model wrote isn't checked here: the host did, by its own rules.
    let strict = json!({"type": "object", "required": ["other"]});
    let providers = Providers::new(&[("rewriter", pass()), ("guard", pass())]);
    let checked = run(&items, &providers, Some(&strict)).await;
    assert!(matches!(checked, Checked::Send { .. }), "{checked:?}");
}

#[tokio::test]
async fn a_denial_wins_over_a_guard_that_could_not_be_asked() {
    let deny = Some(json!({"answer": "deny", "text": "No writes here."}));
    let items = [
        item("away", "validate", "refuse"),
        item("guard", "validate", "refuse"),
    ];
    let providers = Providers::new(&[("away", None), ("guard", deny)]);
    assert_eq!(
        run(&items, &providers, None).await,
        Checked::Refuse {
            reason: PRE_TOOL_DENIED,
            text: "No writes here.".into(),
            changes: vec![],
        }
    );
}

/// A provider that fails, isn't there, or answers what its phase doesn't allow is treated as
/// one that didn't answer, by its subscription's policy.
#[tokio::test]
async fn an_unusable_answer_refuses_or_passes_as_planned() {
    let deny = || Some(json!({"answer": "deny", "text": "no"}));
    let ops = Some(json!({"answer": "ops", "ops": []}));
    let ask = Some(
        json!({"answer": "ask", "ask": {"prompt": "Run?", "expires_at_ms": 5,
        "on_expiry": "deny", "material_damage": false, "late_execution": "execute"}}),
    );
    for (phase, answer) in [
        ("mutate", None),
        ("mutate", deny()),
        ("mutate", ops.clone()),
        ("mutate", Some(json!({"answer": "later"}))),
        ("validate", None),
        ("validate", mutate(json!({"path": "b"}), None)),
        ("validate", ask),
        ("validate", ops),
        ("validate", Some(json!("nonsense"))),
    ] {
        let providers = Providers::new(&[("provider", answer.clone())]);
        let refused = run(&[item("provider", phase, "refuse")], &providers, None).await;
        assert_eq!(
            refused,
            Checked::Refuse {
                reason: PRE_TOOL_UNAVAILABLE,
                text: "pre_tool_unavailable: provider; the tool was not executed".into(),
                changes: vec![],
            },
            "{phase} {answer:?}"
        );
        let passed = run(&[item("provider", phase, "pass")], &providers, None).await;
        let input = json!({"path": "a"});
        assert_eq!(
            passed,
            Checked::Send {
                input,
                changes: vec![]
            },
            "{phase} {answer:?}"
        );
    }
    let providers = Providers::new(&[]);
    let refused = run(&[item("absent", "validate", "refuse")], &providers, None).await;
    assert!(matches!(refused, Checked::Refuse { .. }), "{refused:?}");
}

/// A hook gets the time its subscription was frozen with, and never more than the runner's own
/// bound.
#[tokio::test(start_paused = true)]
async fn a_hook_gets_its_budget_and_at_most_half_a_minute() {
    for (budget, waits) in [(1_500, 1_500), (120_000, 30_000)] {
        let providers = Providers::new(&[("slow", Some(json!("never")))]);
        let mut slow = item("slow", "validate", "refuse");
        slow.subscriptions[0].budget_ms = budget;
        let started = tokio::time::Instant::now();
        let refused = run(&[slow], &providers, None).await;
        assert!(matches!(refused, Checked::Refuse { .. }), "{refused:?}");
        assert_eq!(started.elapsed(), Duration::from_millis(waits));
        let budget = providers.asked.lock().unwrap()[0].2;
        assert_eq!(budget, Duration::from_millis(waits));
    }
}

#[tokio::test]
async fn a_subscription_is_asked_only_about_the_tools_it_lists() {
    let providers = Providers::new(&[("listed", pass()), ("other", pass()), ("every", pass())]);
    let mut listed = item("listed", "validate", "refuse");
    listed.subscriptions[0].tools = Some(vec!["read".into(), "write".into()]);
    let mut other = item("other", "validate", "refuse");
    other.subscriptions[0].tools = Some(vec!["read".into()]);
    let items = [listed, other, item("every", "validate", "refuse")];
    run(&items, &providers, None).await;
    let asked: Vec<_> = providers.asked().into_iter().map(|(m, ..)| m).collect();
    assert_eq!(asked, ["listed", "every"]);
}

/// Hosts are told how long a tool's hooks may take only through its reply limit. The surface
/// itself keeps the tools as the plan offers them, so nothing that compares them or takes
/// their digest sees a change.
#[test]
fn a_tool_with_hooks_gets_a_longer_reply_limit_and_is_otherwise_unchanged() {
    let tools = json!([
        {"name": "write", "input_schema": {}, "reply": {"max_ms": 5_000,
            "hold_argument": {"name": "wait_ms", "default_ms": 1_000, "grace_ms": 100}}},
        {"name": "read", "input_schema": {}, "reply": {"max_ms": 5_000}},
        {"name": "undeclared", "input_schema": {}},
    ]);
    let plain = json!({"generation": 3, "system_text": "text", "tools": tools});

    let mut surface = plain.clone();
    let pre_user: StepItem = serde_json::from_value(json!({"provider": "p", "params": {},
        "subscriptions": [{"hook": "pre_user", "ops": ["append"], "on_unavailable": "pass",
            "budget_ms": 100}]}))
    .unwrap();
    note_waits(&[pre_user], &mut surface);
    serve_waits(&mut surface);
    assert_eq!(surface.to_string(), plain.to_string(), "no pre_tool hook");

    let mut second = item("b", "validate", "refuse");
    second.subscriptions[0].tools = Some(vec!["write".into(), "undeclared".into()]);
    second.subscriptions[0].budget_ms = 90_000;
    let mut first = item("a", "mutate", "refuse");
    first.subscriptions[0].tools = Some(vec!["write".into()]);
    note_waits(&[first, second], &mut surface);
    assert_eq!(
        surface["tools"], plain["tools"],
        "compared and digested as offered"
    );
    assert_eq!(longest_wait(&surface), Duration::from_millis(31_500));
    serve_waits(&mut surface);
    let mut expected = plain;
    expected["tools"][0]["reply"]["max_ms"] = json!(36_500);
    expected["tools"][0]["reply"]["hold_argument"]["grace_ms"] = json!(31_600);
    assert_eq!(surface, expected);
}
