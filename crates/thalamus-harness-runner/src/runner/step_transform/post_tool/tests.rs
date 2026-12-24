use super::*;
use crate::native_tools::result_intake::Policy;
use crate::neutral::provider::CallError;
use serde_json::{json, Value};
use std::sync::Mutex;

/// Each stand-in provider's answer, by module id: a function of the request, or none for a
/// provider that fails. Every request is recorded in the order it came, with its time budget.
type Answer = fn(&Value) -> Option<Value>;

#[derive(Clone, Default)]
struct Providers {
    answers: Vec<(&'static str, Option<Answer>)>,
    asked: Arc<Mutex<Vec<(String, Value, Duration)>>>,
}

struct Provider {
    module: String,
    all: Providers,
}

#[async_trait::async_trait]
impl Route for Provider {
    async fn call(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, CallError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], "transform.hook");
        let request = request["params"].clone();
        let answers = self.all.answers.iter();
        let answer = answers
            .filter(|(name, _)| *name == self.module)
            .find_map(|(_, answer)| *answer)
            .map(|answer| answer(&request));
        let asked = (self.module.clone(), request, budget);
        self.all.asked.lock().unwrap().push(asked);
        match answer {
            Some(Some(answer)) => Ok(json!({"result": answer}).to_string().into_bytes()),
            Some(None) => std::future::pending().await,
            None => Err(CallError::Failed("provider down".into())),
        }
    }
}

impl Providers {
    fn new(answers: &[(&'static str, Option<Answer>)]) -> Self {
        Self {
            answers: answers.to_vec(),
            asked: Arc::default(),
        }
    }

    fn asked(&self) -> Vec<(String, Value)> {
        let asked = self.asked.lock().unwrap();
        let asked = asked.iter();
        asked
            .map(|(m, request, _)| (m.clone(), request.clone()))
            .collect()
    }
}

fn item(module: &str, ops: &[&str], on_unavailable: &str) -> StepItem {
    serde_json::from_value(json!({
        "provider": module, "preset": "strict", "params": {"level": 2},
        "subscriptions": [{"hook": "post_tool", "ops": ops,
            "on_unavailable": on_unavailable, "budget_ms": 1500}],
    }))
    .unwrap()
}

fn hooks(items: Vec<StepItem>, granted: &[&str]) -> CallHooks {
    CallHooks {
        step_id: "msg_1".into(),
        tool: "read".into(),
        tool_call_id: "call_1".into(),
        call_key: "msg_1/call_1".into(),
        items,
        grants: granted
            .iter()
            .map(|module| UserGrant::new(*module, Hook::PostTool, vec!["read".into()]))
            .collect(),
        result_ops: None,
    }
}

async fn run(
    hooks: &CallHooks,
    providers: &Providers,
    body: Value,
    stopping: bool,
) -> (Verdict, PostTool, HookedText) {
    let mut text = HookedText::of_result(&body, None).unwrap();
    let route = |module: &str| {
        Some(Box::new(Provider {
            module: module.to_owned(),
            all: providers.clone(),
        }) as Box<dyn Route>)
    };
    let (verdict, done) = hooks
        .run(
            &mut text,
            false,
            ResultKind::Result,
            "ses_1",
            route,
            &Default::default(),
            || stopping,
        )
        .await;
    (verdict, done, text)
}

fn append(_: &Value) -> Option<Value> {
    Some(
        json!({"answer": "ops", "ops": [{"op": "append", "block": 0, "text": " +a", "note": "n"}]}),
    )
}
fn replace(_: &Value) -> Option<Value> {
    Some(json!({"answer": "ops", "ops": [{"op": "replace", "block": 0, "value": "clean"}]}))
}
fn pass(_: &Value) -> Option<Value> {
    Some(json!({"answer": "pass"}))
}
fn never(_: &Value) -> Option<Value> {
    None
}

/// Every hook sees what the one before left, with the call it belongs to, and the record
/// names who did what without any text of the result.
#[tokio::test]
async fn hooks_run_in_plan_order_each_on_what_the_one_before_left() {
    let providers = Providers::new(&[("rules", Some(append)), ("vault", Some(replace))]);
    let hooks = hooks(
        vec![
            item("rules", &["append"], "pass"),
            item("vault", &["replace"], "refuse"),
            item("rules", &["append"], "pass"),
        ],
        &["vault"],
    );
    let (verdict, done, text) = run(&hooks, &providers, json!("key"), false).await;
    assert_eq!(verdict, Verdict::Answered);
    assert_eq!(text.blocks(), ["clean +a"]);
    let asked = providers.asked();
    let blocks: Vec<_> = asked
        .iter()
        .map(|(_, asked)| asked["blocks"][0].clone())
        .collect();
    assert_eq!(blocks, ["key", "key +a", "clean"]);
    assert_eq!(
        asked[0].1,
        json!({"hook": "post_tool", "step_id": "msg_1", "tool": "read",
            "tool_call_id": "call_1", "call_key": "msg_1/call_1", "blocks": ["key"],
            "is_error": false, "preset": "strict", "params": {"level": 2}})
    );
    let record = serde_json::to_value(&done).unwrap();
    assert_eq!(
        record,
        json!({"changes": [
            {"module": "rules", "op": "append", "note": "n"},
            {"module": "vault", "op": "replace"},
            {"module": "rules", "op": "append", "note": "n"},
        ]})
    );
}

/// `replace` needs the user's grant for this provider and this tool. Without it nothing of
/// the answer is applied, and the subscription's `on_unavailable` decides.
#[tokio::test]
async fn a_replace_without_the_users_grant_is_no_answer() {
    let providers = Providers::new(&[("vault", Some(replace))]);
    for (granted, on_unavailable, verdict, block) in [
        (&["vault"][..], "refuse", Verdict::Answered, "clean"),
        (&["other"][..], "pass", Verdict::Answered, "key"),
        (
            &[][..],
            "refuse",
            Verdict::Withheld(
                "post_tool_unavailable: vault; the tool was executed, and its result was withheld"
                    .into(),
            ),
            "key",
        ),
    ] {
        let hooks = hooks(vec![item("vault", &["replace"], on_unavailable)], granted);
        let (decided, _, text) = run(&hooks, &providers, json!("key"), false).await;
        assert_eq!(decided, verdict, "{granted:?}");
        assert_eq!(text.blocks(), [block], "{granted:?}");
    }
}

#[tokio::test]
async fn an_operation_the_plan_or_the_tool_does_not_allow_is_no_answer() {
    let providers = Providers::new(&[("rules", Some(append))]);
    let mut narrow = hooks(vec![item("rules", &["prepend"], "pass")], &[]);
    let (_, done, text) = run(&narrow, &providers, json!("key"), false).await;
    assert_eq!(text.blocks(), ["key"]);
    assert_eq!(done.unavailable.len(), 1);
    narrow.items = vec![item("rules", &["append"], "pass")];
    narrow.result_ops = Some(vec![Op::Prepend]);
    let (_, done, text) = run(&narrow, &providers, json!("key"), false).await;
    assert_eq!(text.blocks(), ["key"]);
    assert_eq!(done.unavailable.len(), 1);
}

/// Each hook gets its budget and no more, and the hooks after one that is away still see
/// the result when its subscription says `pass`.
#[tokio::test(start_paused = true)]
async fn an_unavailable_hook_passes_or_withholds_as_planned() {
    let providers = Providers::new(&[
        ("slow", Some(never)),
        ("gone", None),
        ("rules", Some(append)),
    ]);
    let passing = hooks(
        vec![
            item("slow", &["append"], "pass"),
            item("gone", &["append"], "pass"),
            item("rules", &["append"], "pass"),
        ],
        &[],
    );
    let started = tokio::time::Instant::now();
    let (verdict, done, text) = run(&passing, &providers, json!("key"), false).await;
    assert_eq!(started.elapsed(), Duration::from_millis(1_500));
    assert_eq!(verdict, Verdict::Answered);
    assert_eq!(text.blocks(), ["key +a"]);
    let missed: Vec<_> = done
        .unavailable
        .iter()
        .map(|u| (&*u.module, u.withheld))
        .collect();
    assert_eq!(missed, [("slow", false), ("gone", false)]);

    let refusing = hooks(
        vec![
            item("gone", &["append"], "refuse"),
            item("rules", &["append"], "pass"),
        ],
        &[],
    );
    let before = providers.asked().len();
    let (verdict, done, _) = run(&refusing, &providers, json!("key"), false).await;
    assert!(
        matches!(verdict, Verdict::Withheld(text) if text.starts_with("post_tool_unavailable: gone;"))
    );
    assert_eq!(done.unavailable[0].withheld, true);
    assert_eq!(providers.asked().len(), before + 1, "nobody else is asked");
}

/// A hook that couldn't be asked because this module is stopping decided nothing: the result
/// counts as not come, whatever the subscription says.
#[tokio::test(start_paused = true)]
async fn a_stopping_module_decides_nothing_for_a_hook_it_could_not_ask() {
    let providers = Providers::new(&[("gone", None)]);
    for on_unavailable in ["pass", "refuse"] {
        let hooks = hooks(vec![item("gone", &["append"], on_unavailable)], &[]);
        let decided = run(&hooks, &providers, json!("key"), true);
        let waited = tokio::time::timeout(Duration::from_secs(3_600), decided).await;
        assert!(waited.is_err(), "{on_unavailable}");
    }
}

/// Before each hook call the blocks are brought down to the bound as JSON, and the hook is
/// told what is missing. What earlier hooks added can use the bound up: then the next hook
/// isn't asked.
#[tokio::test]
async fn the_hook_bound_holds_for_each_hook_of_a_chain() {
    fn long(_: &Value) -> Option<Value> {
        let text = "\n".repeat(400_000);
        Some(json!({"answer": "ops", "ops": [{"op": "append", "block": 0, "text": text}]}))
    }
    let providers = Providers::new(&[
        ("first", Some(long)),
        ("second", Some(long)),
        ("third", Some(pass)),
    ]);
    let result = "0123456789abcde\n".repeat(100_000);
    let hooks = hooks(
        vec![
            item("first", &["append"], "pass"),
            item("second", &["append"], "pass"),
            item("third", &["append"], "pass"),
        ],
        &[],
    );
    let (verdict, done, text) = run(&hooks, &providers, json!(result), false).await;
    assert_eq!(verdict, Verdict::Answered);
    let asked = providers.asked();
    assert_eq!(
        asked.len(),
        2,
        "what the first two added is over the bound alone"
    );
    assert_eq!(done.unavailable[0].module, "third");
    let mut left_out = Vec::new();
    for (module, request) in &asked {
        let blocks = serde_json::to_vec(&request["blocks"]).unwrap();
        assert!(blocks.len() <= HOOK_BLOCKS_MAX_BYTES, "{module}");
        assert!(blocks.len() + 17 > HOOK_BLOCKS_MAX_BYTES, "{module}");
        let own = request["blocks"][0]
            .as_str()
            .unwrap()
            .trim_end_matches('\n');
        let own = own.len() + 1;
        assert_eq!(
            request["cut"]["bytes_omitted"],
            result.len() - own,
            "{module}"
        );
        assert_eq!(
            request["cut"]["lines_omitted"],
            100_000 - own / 16,
            "{module}"
        );
        left_out.push(request["cut"].clone());
    }
    assert!(left_out[1]["bytes_omitted"].as_u64() > left_out[0]["bytes_omitted"].as_u64());
    let now = serde_json::to_value(text.left_out()).unwrap();
    assert_eq!(now, left_out[1]);
}

#[test]
fn a_result_within_the_bound_is_sent_without_a_cut_member() {
    let call = HookCall::new(Subject::PostTool {
        step_id: "s".into(),
        tool: "read".into(),
        tool_call_id: "c".into(),
        call_key: None,
        blocks: vec!["x".into()],
        is_error: true,
    });
    let bare = ResultHookCall {
        call: &call,
        cut: None,
    };
    assert_eq!(json!(bare), json!(call));
    let cut = ResultHookCall {
        call: &call,
        cut: Some(ResultCut::new(3, 40)),
    };
    assert_eq!(
        json!(cut)["cut"],
        json!({"lines_omitted": 3, "bytes_omitted": 40})
    );
}

/// A record that can't be read back doesn't let a result through unseen.
#[tokio::test]
async fn unreadable_hooks_withhold_the_result() {
    use crate::native_tools::result_intake::{Format, ProviderReply};
    let reply = ProviderReply::new(json!({"content": [{"type": "text", "text": "key"}],
        "structuredContent": {"secret": "key"}}));
    let result = reply.read(Policy::current(Format::V1)).ok().unwrap();
    let intake = result
        .settle(&ResultHooks::unreadable(), ResultKind::Result)
        .await;
    let recorded = intake.recorded();
    assert_eq!(recorded["result"]["isError"], true);
    assert_eq!(recorded["result"]["errorCode"], "post_tool_unavailable");
    assert!(!recorded.to_string().contains("key"), "{recorded}");
}
