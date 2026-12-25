use super::*;
use crate::neutral::provider::CallError;
use serde_json::Value;
use std::sync::{Arc, Mutex};

type Answer = fn(&Value) -> Option<Value>;

/// Each stand-in provider's answer, by module id, made from the request; one without an answer
/// fails. Every request is recorded in the order it came.
#[derive(Clone, Default)]
struct Providers {
    answers: Vec<(&'static str, Answer)>,
    asked: Arc<Mutex<Vec<(String, Value)>>>,
}

struct Provider(String, Providers);

#[async_trait::async_trait]
impl Route for Provider {
    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], "transform.hook");
        let request = request["params"].clone();
        let mut answers = self.1.answers.iter();
        let answer = answers.find(|(name, _)| *name == self.0);
        let answer = answer.and_then(|(_, answer)| answer(&request));
        let asked = (self.0.clone(), request);
        self.1.asked.lock().unwrap().push(asked);
        answer
            .map(|answer| json!({"result": answer}).to_string().into_bytes())
            .ok_or_else(|| CallError::Failed("provider down".into()))
    }
}

impl Providers {
    fn new(answers: &[(&'static str, Answer)]) -> Self {
        Self {
            answers: answers.to_vec(),
            asked: Arc::default(),
        }
    }

    /// The module and the blocks of each request.
    fn asked(&self) -> Vec<(String, Value)> {
        let asked = self.asked.lock().unwrap();
        let blocks = asked.iter().map(|(m, r)| (m.clone(), r["blocks"].clone()));
        blocks.collect()
    }

    async fn run(&self, set: &HookSet, blocks: &[&str]) -> Result<Hooked, Refusal> {
        let route = |module: &str| {
            Some(Box::new(Provider(module.to_owned(), self.clone())) as Box<dyn Route>)
        };
        let message = Message {
            session: "ses_1",
            delivery: Some("queue"),
            plan_id: Some("plan-1"),
            reduction_owner: Some("fold"),
            at_ms: 1_700_000_000_000,
        };
        let blocks = blocks.iter().map(|text| (*text).to_owned()).collect();
        ask(set, route, &Default::default(), message, blocks).await
    }
}

fn item(module: &str, ops: &[&str], on_unavailable: &str) -> StepItem {
    serde_json::from_value(json!({"provider": module, "preset": "head", "params": {},
        "subscriptions": [{"hook": "pre_user", "ops": ops, "on_unavailable": on_unavailable,
            "budget_ms": 1500}]}))
    .unwrap()
}

fn set(items: Vec<StepItem>, granted: &[&str]) -> HookSet {
    use cortexkit_role_step_transform_provider::grant::UserGrant;
    HookSet {
        items,
        grants: granted.iter().map(|m| UserGrant::pre_user(*m)).collect(),
    }
}

/// Take the word out of the first block, wherever it stands.
fn hide(request: &Value) -> Option<Value> {
    let text = request["blocks"][0].as_str().unwrap();
    Some(json!({"answer": "ops", "ops": [
        {"op": "replace", "block": 0, "value": text.replace("password", "[hidden]")}]}))
}
fn shout(request: &Value) -> Option<Value> {
    let text = request["blocks"][0].as_str().unwrap().to_uppercase();
    Some(json!({"answer": "ops", "ops": [{"op": "replace", "block": 0, "value": text}]}))
}
fn tag(_: &Value) -> Option<Value> {
    Some(json!({"answer": "ops", "ops": [
        {"op": "prepend", "block": 0, "text": "<!-- +15m --> "},
        {"op": "append", "block": 0, "text": "\n\nmemory hit"}]}))
}
fn pass(_: &Value) -> Option<Value> {
    Some(json!({"answer": "pass"}))
}

#[tokio::test]
async fn a_prepend_and_an_append_reach_the_prompt() {
    let providers = Providers::new(&[("magic-context", tag)]);
    let set = set(
        vec![item("magic-context", &["prepend", "append"], "pass")],
        &[],
    );
    let hooked = providers.run(&set, &["hello"]).await.unwrap();
    assert_eq!(hooked.blocks, ["<!-- +15m --> hello\n\nmemory hit"]);
    assert_eq!(hooked.changed_by, [""; 0]);
    // The route names the session; the request carries the item, the plan and the time.
    let (_, request) = providers.asked.lock().unwrap().remove(0);
    assert_eq!(
        request,
        json!({"hook": "pre_user", "blocks": ["hello"], "delivery": "queue",
            "at_ms": 1_700_000_000_000u64, "preset": "head", "params": {}, "plan_id": "plan-1"})
    );
}

/// The one rule that a person who hides a key relies on: whoever isn't allowed to change the
/// message, the compaction provider included, sees it only after everybody who is.
#[tokio::test]
async fn allowed_modules_are_asked_first_and_nobody_else_sees_what_they_take_out() {
    let answers: [(&str, Answer); 4] = [
        ("fold", tag),
        ("reader", pass),
        ("hide", hide),
        ("shout", shout),
    ];
    let providers = Providers::new(&answers);
    let set = set(
        vec![
            item("fold", &["prepend", "append"], "refuse"),
            item("reader", &[], "refuse"),
            item("hide", &["replace"], "refuse"),
            item("shout", &["replace"], "refuse"),
        ],
        &["shout", "hide"],
    );
    let hooked = providers.run(&set, &["my password"]).await.unwrap();
    let asked = providers.asked();
    let order: Vec<&str> = asked.iter().map(|(module, _)| &**module).collect();
    assert_eq!(
        order,
        ["hide", "shout", "fold", "reader"],
        "the plan's order in each group"
    );
    assert_eq!(asked[1].1, json!(["my [hidden]"]));
    for (module, blocks) in &asked[2..] {
        let blocks = blocks.to_string();
        assert!(
            !blocks.to_lowercase().contains("password"),
            "{module}: {blocks}"
        );
    }
    assert_eq!(hooked.blocks, ["<!-- +15m --> MY [HIDDEN]\n\nmemory hit"]);
    assert_eq!(hooked.changed_by, ["hide", "shout"]);
}

/// Naming a module says that the text isn't what the person wrote. Adding to it, or answering
/// the same text, doesn't make it so, and the compaction provider is part of the chat itself.
#[tokio::test]
async fn only_a_module_that_replaced_something_is_named_and_never_the_compaction_provider() {
    let answers: [(&str, Answer); 3] = [("fold", shout), ("tag", tag), ("hide", hide)];
    let providers = Providers::new(&answers);
    let all: &[&str] = &["prepend", "append", "replace"];
    let items = || {
        ["tag", "hide", "fold"]
            .map(|module| item(module, all, "refuse"))
            .to_vec()
    };
    let hooked = providers
        .run(&set(items(), &["tag", "hide"]), &["hi"])
        .await;
    let hooked = hooked.unwrap();
    assert_eq!(hooked.blocks, ["<!-- +15M --> HI\n\nMEMORY HIT"]);
    assert_eq!(hooked.changed_by, [""; 0]);
    let hooked = providers
        .run(&set(items(), &["tag", "hide", "fold"]), &["hi"])
        .await;
    assert_eq!(hooked.unwrap().changed_by, [""; 0], "it has a grant, too");
}

/// A `replace` needs the user's grant in the plan. Without it, nothing of the answer is used,
/// and the subscription's `on_unavailable` decides. A module that may only read may not add.
#[tokio::test]
async fn an_answer_that_is_not_allowed_counts_as_none() {
    let providers = Providers::new(&[("hide", hide), ("reader", tag)]);
    let refused = |refusal: Refusal| {
        assert_eq!(refusal.code, "pre_user_unavailable");
        let said = json!(refusal).to_string();
        assert!(!said.contains("password"), "{said}");
        refusal.detail
    };
    for (module, ops) in [
        ("hide", &["replace"][..]),
        ("hide", &["append"]),
        ("reader", &[]),
    ] {
        let passing = set(vec![item(module, ops, "pass")], &[]);
        let hooked = providers.run(&passing, &["my password"]).await.unwrap();
        assert_eq!(hooked.blocks, ["my password"], "{module} {ops:?}");
        assert!(hooked.changed_by.is_empty());
        let refusing = set(vec![item(module, ops, "refuse")], &[]);
        let refusal = providers
            .run(&refusing, &["my password"])
            .await
            .unwrap_err();
        assert_eq!(refused(refusal), Some(json!({"provider": module})));
    }
    // The grant of another module, or one for tool results, doesn't help.
    let others = set(vec![item("hide", &["replace"], "refuse")], &["reader"]);
    refused(providers.run(&others, &["my password"]).await.unwrap_err());
}

#[tokio::test]
async fn an_unavailable_hook_passes_or_refuses_as_planned() {
    let providers = Providers::default();
    for granted in [&[][..], &["away"]] {
        let passing = set(vec![item("away", &["replace"], "pass")], granted);
        let hooked = providers.run(&passing, &["hello"]).await.unwrap();
        assert_eq!(hooked.blocks, ["hello"]);
        let refusing = set(vec![item("away", &["replace"], "refuse")], granted);
        let refusal = providers.run(&refusing, &["hello"]).await.unwrap_err();
        assert_eq!(refusal.code, "pre_user_unavailable");
    }
}
