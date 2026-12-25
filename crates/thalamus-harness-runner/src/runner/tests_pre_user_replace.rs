//! A module that the user allowed to change messages takes a word out (llm-runner §11.2). For
//! each way a message can come in: the host gets only the text after it, and nothing of the
//! runner's own, down to the free pages of its store and its log lines, has the word.
use super::stand_in::{binding_as, fixture, owner, Fixture};
use super::test_providers::{attach_to_runner, Mc};
use super::tests::worker_plan;
use super::*;
use std::sync::Arc;

/// No twelve characters of it occur in any other text here, so half of it is found as surely
/// as all of it.
pub(super) const SECRET: &str = "no-Q7vWz2LrT9xKc4NmB8yHd3FgJ6pRs5aUeXo1ViGwDtMhZqCnYbKf";
pub(super) const HIDDEN: &str = "[hidden]";

/// Everything that is logged, whatever its level.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<String>>>);

impl crate::test_tracing::Capture for Lines {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Text(String);
        impl tracing::field::Visit for Text {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!("{field}={value:?} ");
            }
        }
        let mut text = Text(String::new());
        event.record(&mut text);
        self.0.lock().unwrap().push(text.0);
    }
}

fn hooks(module: &str, ops: &[&str]) -> Value {
    json!({"provider": module, "params": {}, "subscriptions": [{"hook": "pre_user",
        "ops": ops, "on_unavailable": "refuse", "budget_ms": 1500}]})
}

/// What the modules answer. `hide` takes the secret out, `memory` adds a line with all that it
/// saw, and any other fails.
fn answer(module: &str, request: &Value) -> Option<Value> {
    let text = request["blocks"][0].as_str()?;
    let op = match module {
        "hide" => json!({"op": "replace", "block": 0, "value": text.replace(SECRET, HIDDEN)}),
        "memory" => json!({"op": "append", "block": 0, "text": format!("\n(seen: {text})")}),
        _ => return None,
    };
    Some(json!({"answer": "ops", "ops": [op]}))
}

pub(super) struct Rig {
    pub f: Fixture,
    pub mc: Arc<Mc>,
    pub reference: String,
    lines: Lines,
    _logging: crate::test_tracing::Guard,
    /// Everything that a caller was answered.
    answers: Mutex<Vec<String>>,
}

impl Rig {
    pub fn new() -> Self {
        let lines = Lines::default();
        let logging = crate::test_tracing::enter(lines.clone());
        let f = fixture();
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.runner, &f.store, &mc);
        *mc.message_hook.lock().unwrap() = Some(Arc::new(answer));
        *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [
            {"hook": "pre_user", "ops": ["prepend", "append", "replace"],
                "on_unavailable": "refuse", "budget_ms": 1500}]}));
        Self {
            f,
            mc,
            reference: owner().session_ref().unwrap(),
            lines,
            _logging: logging,
            answers: Mutex::default(),
        }
    }

    /// A plan in which `hide` may change messages and stands behind `memory`, which may not.
    pub fn plan(also: &[&str]) -> Value {
        let mut plan = worker_plan();
        let mut items = vec![hooks("memory", &["append"]), hooks("hide", &["replace"])];
        items.extend(also.iter().map(|module| hooks(module, &["append"])));
        plan["step_transform_items"] = json!(items);
        plan["user_grants"] = json!([{"module": "hide", "hook": "pre_user"}]);
        plan["senders"] =
            json!([
                cortexkit_role_llm_runner::delivery_order::PlanSender::new("aft").with_idle_start()
            ]);
        plan
    }

    pub async fn call(&self, binding: &Binding, op: &str, params: Value) -> Result<Value, Refusal> {
        let answered = self.f.call(binding, op, params).await;
        let said = match &answered {
            Ok(value) => value.to_string(),
            Err(refusal) => format!("{refusal:?}"),
        };
        self.answers.lock().unwrap().push(said);
        answered
    }

    pub async fn send(&self, send_id: &str, more: Value) -> Result<Value, Refusal> {
        let mut params = json!({"prompt": format!("The key is {SECRET}."), "send_id": send_id});
        let more = more.as_object().unwrap().clone();
        params.as_object_mut().unwrap().extend(more);
        self.call(&owner(), "session.send", params).await
    }

    /// Start the session with a message that holds the secret, and let its turn run.
    pub async fn start(&self) {
        let plan = Self::plan(&[]);
        self.send("first", json!({"plan": plan})).await.unwrap();
        self.settle().await;
    }

    pub async fn settle(&self) {
        self.f.handover_finished(&self.reference).await;
        self.f.observe(&self.reference).await;
    }

    pub async fn finish_turn(&self) {
        self.f.host.answer(&self.f.host.only(), "done");
        self.settle().await;
    }

    fn restart(&mut self) {
        self.f.restart();
        attach_to_runner(&self.f.runner, &self.f.store, &self.mc);
    }

    /// The texts that the host was given, which is all that its own files can hold.
    pub fn given(&self) -> Vec<String> {
        let rows = self.f.host.session(|session| session.rows.clone());
        let mut given: Vec<String> = rows
            .iter()
            .filter(|row| row["type"] == "user")
            .map(|row| row["text"].as_str().unwrap().to_owned())
            .collect();
        let waiting = self.f.host.session(|session| session.inbox.clone());
        given.extend(waiting.into_iter().map(|(_, _, text)| text));
        given
    }

    pub fn stored(&self, sender: &str, send_id: &str) -> SendRecord {
        let key = json!([sender, send_id]).to_string();
        let store = &self.f.runner.store;
        store
            .read(&self.reference, |tx| tx.send(&key))
            .unwrap()
            .unwrap()
    }

    /// Fail if a piece of the secret is in the store's files, in anything a reader gets, in an
    /// answer, in the log or with the host.
    pub async fn has_no_piece_of_the_secret(&self, what: &str) {
        let clean = |text: &str, place: &str| {
            let mut pieces = SECRET.as_bytes().windows(12);
            let found = pieces.find(|piece| text.contains(std::str::from_utf8(piece).unwrap()));
            assert_eq!(found, None, "{what}: in {place}: {text}");
        };
        let held = crate::test_seams::holds_a_piece(&self.f.store, SECRET);
        assert_eq!(held, None, "{what}");
        for (op, params) in [
            (
                "session.read",
                json!({"include_display_facts": true, "include_originals": true}),
            ),
            ("session.history", json!({"limit": 50})),
            ("session.history", json!({"limit": 50, "form": "display"})),
            ("session.head", json!({})),
        ] {
            let _ = self.call(&owner(), op, params).await;
        }
        let store = &self.f.runner.store;
        let events = store.events_after(&self.reference, None, 500).unwrap();
        for (_, event) in events {
            clean(&event.to_string(), "an event");
        }
        for said in self.answers.lock().unwrap().iter() {
            clean(said, "an answer");
        }
        let lines = self.lines.0.lock().unwrap();
        assert!(!lines.is_empty(), "nothing was logged");
        for line in lines.iter() {
            clean(line, "the log");
        }
        for text in self.given() {
            clean(&text, "the host's own files");
        }
        // Nor does a module without the permission see it.
        for call in self.mc.calls_to("transform.hook") {
            if call["provider"] != "hide" {
                clean(&call.to_string(), "another module's request");
            }
        }
    }
}

/// The message as the hooks of [`Rig::plan`] leave it.
pub(super) fn changed() -> String {
    format!("The key is {HIDDEN}.\n(seen: The key is {HIDDEN}.)")
}

impl Rig {
    /// The user messages of every kind of read, as `(text or parts, changed_by)`.
    async fn marks(&self) -> Vec<Vec<Value>> {
        let mut marks = Vec::new();
        for (op, params) in [
            ("session.read", json!({})),
            ("session.read", json!({"include_display_facts": true})),
            ("session.read", json!({"media": "descriptors"})),
            ("session.history", json!({"limit": 50})),
            ("session.history", json!({"limit": 50, "form": "display"})),
        ] {
            let page = self.call(&owner(), op, params).await.unwrap();
            let messages = page["messages"].as_array().or(page["entries"].as_array());
            let messages = messages.unwrap_or_else(|| panic!("{op}: {page}")).clone();
            let users = messages.into_iter().filter_map(|entry| {
                let row = if entry["row"].is_object() {
                    &entry["row"]
                } else {
                    &entry
                };
                let user = row["role"] == "user" || entry["message"]["type"] == "user";
                user.then(|| row.get("changed_by").cloned().unwrap_or_default())
            });
            marks.push(users.collect());
        }
        marks
    }

    /// The `changed_by` of the live events of each stored message, start and finish.
    fn live_marks(&self, since: &mut subscribe::Subscription) -> Vec<(String, String, Value)> {
        let mut events = Vec::new();
        loop {
            let page = self.f.runner.poll(since).unwrap();
            if page.is_empty() {
                return events;
            }
            for frame in page {
                // Frames without a live event don't have the member at all.
                assert_ne!(frame.get("event"), Some(&Value::Null), "{frame}");
                let event = &frame["event"];
                let kind = event["type"].as_str().unwrap_or_default();
                if kind.starts_with("message_") {
                    let mid = event["mid"].as_str().unwrap().to_owned();
                    let by = event.get("changed_by").cloned().unwrap_or_default();
                    events.push((mid, kind.to_owned(), by));
                }
            }
        }
    }
}

/// Every read of a changed message, and both of its live events, say who changed it, also after
/// a restart and to a reader that comes later. Nothing is said of any other message.
#[tokio::test]
async fn readers_see_which_module_changed_a_message() {
    let mut rig = Rig::new();
    let plan = Rig::plan(&[]);
    rig.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    rig.settle().await;
    rig.finish_turn().await;
    let session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    assert!(!session.changed_messages, "reads would look for nothing");
    rig.send("second", json!({})).await.unwrap();
    rig.settle().await;
    rig.send("third", json!({"delivery": "steer"}))
        .await
        .unwrap();
    rig.settle().await;
    rig.finish_turn().await;
    let expected = [Value::Null, json!(["hide"]), json!(["hide"])];
    for restarted in [false, true] {
        if restarted {
            rig.restart();
        }
        for (at, marks) in rig.marks().await.into_iter().enumerate() {
            assert_eq!(marks, expected, "read {at}, restarted: {restarted}");
        }
        let from = json!({"from": "start"});
        let mut reader = rig.f.runner.subscribe(&owner(), &from).await.unwrap();
        let live = rig.live_marks(&mut reader);
        let users: Vec<_> = rig.f.host.session(|session| {
            let rows = session.rows.iter().filter(|row| row["type"] == "user");
            rows.map(|row| row["id"].as_str().unwrap().to_owned())
                .collect()
        });
        for (mid, kind, by) in &live {
            let at = users.iter().position(|user| user == mid);
            let expected = at.map(|at| expected[at].clone()).unwrap_or_default();
            assert_eq!(*by, expected, "{mid} {kind}");
        }
        for mid in &users {
            let of = live.iter().filter(|(of, ..)| of == mid).count();
            assert_eq!(of, 2, "{mid}: {live:?}");
        }
    }
}

#[tokio::test]
async fn the_first_message_and_a_later_one_reach_the_host_and_the_store_only_as_changed() {
    let rig = Rig::new();
    rig.start().await;
    assert_eq!(rig.given(), [changed()]);
    assert_eq!(rig.stored("prefrontal-core", "first").changed_by, ["hide"]);
    rig.has_no_piece_of_the_secret("the first message").await;
    rig.finish_turn().await;

    rig.send("second", json!({})).await.unwrap();
    rig.settle().await;
    assert_eq!(rig.given(), [changed(), changed()]);
    assert_eq!(rig.stored("prefrontal-core", "second").changed_by, ["hide"]);
    // A message that the module leaves alone isn't marked.
    rig.finish_turn().await;
    rig.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "third"}),
    )
    .await
    .unwrap();
    assert!(rig.stored("prefrontal-core", "third").changed_by.is_empty());
    rig.has_no_piece_of_the_secret("later messages").await;
}

#[tokio::test]
async fn a_steer_an_interrupt_and_a_waiting_message_are_kept_only_as_changed() {
    for (name, how) in [
        ("steer", json!({"delivery": "steer"})),
        ("interrupt", json!({"delivery": "interrupt"})),
        ("queue", json!({"delivery": "queue"})),
        ("steer first", json!({"delivery": ["steer", "idle_start"]})),
        ("waiting for a tool", json!({"delivery": ["tool_result"]})),
        ("waiting for the turn", json!({"delivery": ["idle_start"]})),
    ] {
        let mut rig = Rig::new();
        rig.start().await;
        rig.send("next", how).await.unwrap();
        rig.has_no_piece_of_the_secret(name).await;
        assert_eq!(rig.stored("prefrontal-core", "next").changed_by, ["hide"]);
        // Another instance of the module takes over while it waits.
        rig.restart();
        rig.settle().await;
        rig.call(&owner(), "session.send_status", json!({"send_id": "next"}))
            .await
            .unwrap();
        rig.finish_turn().await;
        rig.finish_turn().await;
        let asked = rig.mc.calls_to("transform.hook").len();
        assert_eq!(
            asked, 4,
            "{name}: a message whose hooks ran passes them again"
        );
        rig.has_no_piece_of_the_secret(&format!("{name}, delivered"))
            .await;
        for text in rig.given() {
            assert_eq!(text, changed(), "{name}");
        }
    }
}

/// A sender that isn't the person goes the same way.
#[tokio::test]
async fn a_message_of_another_sender_is_kept_only_as_changed() {
    let rig = Rig::new();
    rig.start().await;
    let params = json!({"prompt": format!("Found {SECRET}"), "send_id": "note",
        "delivery": ["tool_result", "idle_start"], "dedupe_key": "note"});
    let aft = binding_as("aft");
    rig.call(&aft, "session.send", params.clone())
        .await
        .unwrap();
    let mut newer = params;
    newer["send_id"] = json!("newer");
    rig.call(&aft, "session.send", newer).await.unwrap();
    rig.has_no_piece_of_the_secret("a waiting notice and the one it replaced")
        .await;
    rig.finish_turn().await;
    assert_eq!(rig.stored("aft", "newer").changed_by, ["hide"]);
    rig.has_no_piece_of_the_secret("a notice").await;
}

/// A refused message is written nowhere, whoever refused it.
#[tokio::test]
async fn a_message_that_a_hook_refuses_leaves_nothing() {
    // `strict` is asked after the secret is gone, and doesn't answer.
    let rig = Rig::new();
    let plan = Rig::plan(&["strict"]);
    let refusal = rig.send("first", json!({"plan": plan})).await.unwrap_err();
    assert_eq!(refusal.code, "pre_user_unavailable");
    assert_eq!(refusal.detail, Some(json!({"provider": "strict"})));
    rig.lacks_the_secret_without_a_session().await;

    // `hide` itself doesn't answer.
    let rig = Rig::new();
    *rig.mc.message_hook.lock().unwrap() = Some(Arc::new(|_, _| None));
    let plan = Rig::plan(&[]);
    let refusal = rig.send("first", json!({"plan": plan})).await.unwrap_err();
    assert_eq!(refusal.detail, Some(json!({"provider": "hide"})));
    rig.lacks_the_secret_without_a_session().await;

    let rig = Rig::new();
    rig.start().await;
    *rig.mc.message_hook.lock().unwrap() = Some(Arc::new(|_, _| None));
    for delivery in ["steer", "queue", "interrupt"] {
        let refusal = rig.send(delivery, json!({"delivery": delivery})).await;
        assert_eq!(refusal.unwrap_err().code, "pre_user_unavailable");
    }
    assert_eq!(rig.given(), [changed()]);
    rig.has_no_piece_of_the_secret("refused messages").await;
}

impl Rig {
    async fn lacks_the_secret_without_a_session(&self) {
        let held = crate::test_seams::holds_a_piece(&self.f.store, SECRET);
        assert_eq!(held, None);
        for said in self.answers.lock().unwrap().iter() {
            assert!(!said.contains(&SECRET[..12]), "{said}");
        }
        for line in self.lines.0.lock().unwrap().iter() {
            assert!(!line.contains(&SECRET[..12]), "{line}");
        }
    }
}

/// A caller that missed the answer sends the same again. It is known by the digest of its own
/// words, so the module isn't asked twice, and no answer tells the words of the other request.
#[tokio::test]
async fn a_repeated_send_is_answered_from_its_record_without_the_words() {
    let mut rig = Rig::new();
    rig.start().await;
    let plan = Rig::plan(&[]);
    for restarted in [false, true] {
        if restarted {
            rig.restart();
        }
        rig.send("first", json!({"plan": plan})).await.unwrap();
        let other = json!({"prompt": "something else", "send_id": "first", "plan": plan});
        let refusal = rig.call(&owner(), "session.send", other).await.unwrap_err();
        assert_eq!(refusal.code, "send_id_reuse");
        assert_eq!(refusal.detail, Some(json!({"field": "prompt"})));
    }
    assert_eq!(rig.mc.calls_to("transform.hook").len(), 2);
    assert_eq!(rig.given(), [changed()]);
    rig.has_no_piece_of_the_secret("a repeated send").await;
}

#[tokio::test]
async fn a_withdrawn_message_leaves_nothing() {
    let rig = Rig::new();
    rig.start().await;
    rig.send("next", json!({"delivery": ["idle_start"]}))
        .await
        .unwrap();
    rig.call(
        &owner(),
        "session.retract",
        json!({"submission_id": "next"}),
    )
    .await
    .unwrap();
    rig.has_no_piece_of_the_secret("a withdrawn message").await;
}

/// What a person types into the host itself is changed the same way. Such a message has no
/// send, so the log says who changed it, and not what.
#[tokio::test]
async fn a_typed_message_is_changed_and_the_log_names_the_module() {
    let rig = Rig::new();
    rig.start().await;
    let typed = vec![format!("The key is {SECRET}.")];
    let blocks = rig
        .f
        .runner
        .pre_user_typed(&rig.reference, Some("msg_7"), typed)
        .await
        .unwrap();
    assert_eq!(blocks, [changed()]);
    let lines = rig.lines.0.lock().unwrap().clone();
    let said = lines.iter().find(|line| line.contains("msg_7")).unwrap();
    assert!(said.contains(r#"["hide"]"#), "{said}");
    rig.has_no_piece_of_the_secret("a typed message").await;
}

/// A harness that doesn't keep these rules takes no plan that relies on them, and no harness
/// takes a grant that means nothing.
#[tokio::test]
async fn a_grant_for_messages_is_taken_only_where_the_rules_are_kept() {
    use cortexkit_role_llm_runner::capabilities::PRE_USER_REPLACE;
    let decode = |grant: Value, groups: &[&str]| {
        let mut plan = worker_plan();
        plan["user_grants"] = json!([grant]);
        let plan = plan.as_object().unwrap();
        let decoded = plan::PlanSpec::decode_with(plan, true, groups, Default::default());
        decoded
            .map(|spec| spec.user_grants.len())
            .map_err(|refusal| refusal.detail.unwrap()["field"].clone())
    };
    let refused = Err(json!("plan.user_grants"));
    let declared = declared_host_groups(host::OPENCODE2);
    let without: Vec<&str> = declared
        .iter()
        .copied()
        .filter(|group| *group != PRE_USER_REPLACE)
        .collect();
    let grant = json!({"module": "hide", "hook": "pre_user"});
    assert_eq!(decode(grant.clone(), &declared), Ok(1));
    assert_eq!(decode(grant, &without), refused);
    for wrong in [
        json!({"module": "hide", "hook": "pre_user", "tools": []}),
        json!({"module": "hide", "hook": "pre_tool", "tools": ["bash"]}),
    ] {
        assert_eq!(decode(wrong, &declared), refused);
    }
}

/// A plan as Agent Coordination writes it for a module that the person allowed, byte for byte.
const RECORDED: &str = include_str!(
    "../../../thalamus-harness-module/test-vectors/module-hooks-permission-v1/plan-with-user-grants.json"
);

/// Our reading takes the recorded plan as it is, wherever the rules for messages are kept, and
/// asks what it says: the module first about a message and about each result, with its grants.
#[tokio::test]
async fn the_recorded_plan_of_an_allowed_module_is_read_as_it_stands() {
    use cortexkit_role_llm_runner::capabilities::PRE_USER_REPLACE;
    use cortexkit_role_step_transform_provider::grant::UserGrant;
    use cortexkit_role_step_transform_provider::subscription::{Hook, Op};
    let plan: Value = serde_json::from_str(RECORDED).unwrap();
    let decode = |groups: &[&str]| {
        let plan = plan.as_object().unwrap();
        plan::PlanSpec::decode_with(plan, true, groups, Default::default())
    };
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        let groups = declared_host_groups(harness);
        assert!(groups.contains(&PRE_USER_REPLACE), "{harness}");
        let spec = decode(&groups).unwrap();
        let tools = vec!["bash".to_owned(), "read".to_owned()];
        assert_eq!(
            spec.user_grants,
            [
                UserGrant::pre_user("key-guard"),
                UserGrant::post_tool("key-guard", tools)
            ]
        );
        let [item] = &spec.step_items[..] else {
            panic!("{:?}", spec.step_items);
        };
        assert_eq!(item.provider, "key-guard");
        assert_eq!(item.preset.as_deref(), Some("worker"));
        let asked: Vec<_> = item
            .subscriptions
            .iter()
            .map(|asked| (&asked.hook, &asked.ops[..], asked.reads_structured))
            .collect();
        assert_eq!(
            asked,
            [
                (&Hook::PreUser, &[Op::Replace][..], false),
                (
                    &Hook::PostTool,
                    &[Op::Replace, Op::ReplaceStructured][..],
                    true
                ),
            ]
        );
        let others: Vec<&str> = groups
            .into_iter()
            .filter(|g| *g != PRE_USER_REPLACE)
            .collect();
        let refusal = decode(&others).map(|_| ()).unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail, Some(json!({"field": "plan.user_grants"})));
    }

    // And through a send: the provider's own declaration covers it, and its grant works.
    let rig = Rig::new();
    let mut declared = plan["step_transform_items"][0]["subscriptions"].clone();
    declared[0]["ops"] = json!(["replace"]);
    *rig.mc.declaration.lock().unwrap() = Some(json!({ "subscriptions": declared }));
    *rig.mc.message_hook.lock().unwrap() = Some(Arc::new(|module, request| {
        assert_eq!(module, "key-guard");
        answer("hide", request)
    }));
    rig.send("first", json!({"plan": plan})).await.unwrap();
    rig.settle().await;
    assert_eq!(rig.given(), [format!("The key is {HIDDEN}.")]);
    assert_eq!(
        rig.stored("prefrontal-core", "first").changed_by,
        ["key-guard"]
    );
}
