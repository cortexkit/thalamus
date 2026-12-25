use super::*;
use crate::native_tools::result_intake::Policy;
use crate::neutral::provider::CallError;
use cortexkit_role_llm_runner::tool_result_limit::HOOK_BLOCKS_MAX_BYTES;
use serde_json::{json, Value};
use std::sync::Mutex;

/// Each stand-in provider's answer, by module id: a function of the request, or none for a
/// provider that fails. Every request is recorded in the order it came, with its time budget.
type Hooked = fn(&Value) -> Option<Value>;

#[derive(Clone, Default)]
struct Providers {
    answers: Vec<(&'static str, Option<Hooked>)>,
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
    fn new(answers: &[(&'static str, Option<Hooked>)]) -> Self {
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
        plan_id: Some("plan-1".into()),
        items,
        grants: granted
            .iter()
            .map(|module| UserGrant::post_tool(*module, vec!["read".into()]))
            .collect(),
        result_ops: None,
    }
}

/// The plan that `hooks` came from as the latest accepted one.
fn accepted(hooks: &CallHooks) -> HookSet {
    HookSet {
        items: hooks.items.clone(),
        grants: hooks.grants.clone(),
    }
}

async fn run(
    hooks: &CallHooks,
    providers: &Providers,
    body: Value,
    stopping: bool,
) -> (Verdict, PostTool, HookedReply) {
    run_with(hooks, providers, body, stopping, true).await
}

/// [`run`] on a harness that declares `hook_structured`, or on one that doesn't.
async fn run_with(
    hooks: &CallHooks,
    providers: &Providers,
    body: Value,
    stopping: bool,
    sends_data: bool,
) -> (Verdict, PostTool, HookedReply) {
    let mut reply = HookedReply::of_result(&body, None).unwrap();
    let route = |module: &str| {
        Some(Box::new(Provider {
            module: module.to_owned(),
            all: providers.clone(),
        }) as Box<dyn Route>)
    };
    let (verdict, done) = hooks
        .run(
            &mut reply,
            false,
            ResultKind::Result,
            sends_data,
            "ses_1",
            route,
            &Default::default(),
            || Some(accepted(hooks)),
            || stopping,
        )
        .await;
    (verdict, done, reply)
}

/// The text of `reply` as another hook would get it.
fn blocks(mut reply: HookedReply) -> Vec<String> {
    reply.request(false).unwrap().unwrap().blocks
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

/// Every hook sees what the one before left, with the call it belongs to. A provider that may
/// replace the result comes after all others, so that nobody adds something behind it unseen.
/// The record names who did what without any text of the result.
#[tokio::test]
async fn hooks_run_in_plan_order_with_granted_providers_last_each_on_what_the_one_before_left() {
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
    assert_eq!(blocks(text), ["clean"]);
    let asked = providers.asked();
    let blocks: Vec<_> = asked
        .iter()
        .map(|(_, asked)| asked["blocks"][0].clone())
        .collect();
    assert_eq!(blocks, ["key", "key +a", "key +a +a"]);
    assert_eq!(
        asked[0].1,
        json!({"hook": "post_tool", "step_id": "msg_1", "tool": "read",
            "tool_call_id": "call_1", "call_key": "msg_1/call_1", "blocks": ["key"],
            "is_error": false, "preset": "strict", "params": {"level": 2},
            "plan_id": "plan-1"})
    );
    let record = serde_json::to_value(&done).unwrap();
    assert_eq!(
        record,
        json!({"changes": [
            {"module": "rules", "op": "append", "note": "n"},
            {"module": "rules", "op": "append", "note": "n"},
            {"module": "vault", "op": "replace"},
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
        assert_eq!(blocks(text), [block], "{granted:?}");
    }
}

#[tokio::test]
async fn an_operation_the_plan_or_the_tool_does_not_allow_is_no_answer() {
    let providers = Providers::new(&[("rules", Some(append))]);
    let mut narrow = hooks(vec![item("rules", &["prepend"], "pass")], &[]);
    let (_, done, text) = run(&narrow, &providers, json!("key"), false).await;
    assert_eq!(blocks(text), ["key"]);
    assert_eq!(done.unavailable.len(), 1);
    narrow.items = vec![item("rules", &["append"], "pass")];
    narrow.result_ops = Some(vec![Op::Prepend]);
    let (_, done, text) = run(&narrow, &providers, json!("key"), false).await;
    assert_eq!(blocks(text), ["key"]);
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
    assert_eq!(blocks(text), ["key +a"]);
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
    assert!(done.unavailable[0].withheld);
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
    // The last hook that was asked got as much of the tool's text as the result still has.
    let (_, cut) = text.finish(json!(result), None, None);
    assert!(cut.unwrap().bytes_omitted as u64 > left_out[1]["bytes_omitted"].as_u64().unwrap());
}

#[tokio::test]
async fn a_result_within_the_bound_is_sent_without_a_cut_member_and_with_the_plans_identity() {
    let providers = Providers::new(&[("rules", Some(pass))]);
    let mut hooks = hooks(vec![item("rules", &["append"], "pass")], &[]);
    run(&hooks, &providers, json!("x"), false).await;
    let (_, request) = providers.asked().remove(0);
    assert!(request.get("cut").is_none(), "{request}");
    assert_eq!(request["plan_id"], "plan-1");
    // A call recorded before the identity was kept says nothing about it.
    hooks.plan_id = None;
    run(&hooks, &providers, json!("x"), false).await;
    let (_, request) = providers.asked().remove(1);
    assert!(request.get("plan_id").is_none(), "{request}");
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

/// `item` for a provider that also reads structured data.
fn reader(module: &str, ops: &[&str], on_unavailable: &str) -> StepItem {
    let mut item = serde_json::to_value(item(module, ops, on_unavailable)).unwrap();
    item["subscriptions"][0]["reads_structured"] = json!(true);
    serde_json::from_value(item).unwrap()
}

fn hide(request: &Value) -> Option<Value> {
    let ops = json!([
        {"op": "replace", "block": 0, "value": "clean"},
        {"op": "replace_structured", "value": {"secret": "clean"}, "note": "hidden"},
    ]);
    let ops = if request["blocks"] == json!([]) {
        json!([ops[1]])
    } else {
        ops
    };
    Some(json!({"answer": "ops", "ops": ops}))
}

fn with_data() -> Value {
    json!({"content": [{"type": "text", "text": "key"}], "structuredContent": {"secret": "key"}})
}

/// The data goes to a hook that asked for it, as the hook before left it, and to no other. The
/// record says who replaced it, without a value.
#[tokio::test]
async fn structured_data_goes_to_the_hooks_that_read_it() {
    let providers = Providers::new(&[
        ("vault", Some(hide)),
        ("plain", Some(pass)),
        ("later", Some(pass)),
    ]);
    let hooks = hooks(
        vec![
            item("plain", &[], "pass"),
            reader("vault", &["replace", "replace_structured"], "refuse"),
            reader("later", &["replace"], "pass"),
        ],
        &["vault", "later"],
    );
    let (verdict, done, reply) = run(&hooks, &providers, with_data(), false).await;
    assert_eq!(verdict, Verdict::Answered);
    let asked: Vec<_> = providers
        .asked()
        .into_iter()
        .map(|(module, request)| (module, request.get("structured").cloned()))
        .collect();
    assert_eq!(
        asked,
        [
            ("plain".to_owned(), None),
            ("vault".to_owned(), Some(json!({"secret": "key"}))),
            ("later".to_owned(), Some(json!({"secret": "clean"}))),
        ]
    );
    let record = serde_json::to_value(&done).unwrap();
    assert_eq!(
        record,
        json!({"changes": [
            {"module": "vault", "op": "replace"},
            {"module": "vault", "op": "replace_structured", "note": "hidden"},
        ]})
    );
    assert_eq!(
        reply.finish(with_data(), None, None).0,
        json!({"content": [{"type": "text", "text": "clean"}],
            "structuredContent": {"secret": "clean"}})
    );
}

/// A result that has only data is for the hooks that read it, and for no other.
#[tokio::test]
async fn a_result_of_data_alone_goes_only_to_a_hook_that_reads_it() {
    let providers = Providers::new(&[("vault", Some(hide)), ("plain", None)]);
    let hooks = hooks(
        vec![
            item("plain", &[], "refuse"),
            reader("vault", &["replace", "replace_structured"], "refuse"),
        ],
        &["vault"],
    );
    let body = json!({"structuredContent": {"secret": "key"}});
    let (verdict, _, reply) = run(&hooks, &providers, body.clone(), false).await;
    assert_eq!(verdict, Verdict::Answered);
    assert_eq!(providers.asked().len(), 1);
    assert_eq!(
        reply.finish(body, None, None).0,
        json!({"structuredContent": {"secret": "clean"}})
    );
}

/// On a harness that doesn't declare `hook_structured` the request says nothing of the data.
/// An answer that replaces it anyway is no answer, and the subscription says what follows. So
/// it is when the data's reading or the grant was taken away, or the value isn't an object.
#[tokio::test]
async fn data_that_was_not_sent_can_not_be_replaced() {
    fn array(_: &Value) -> Option<Value> {
        Some(json!({"answer": "ops", "ops": [{"op": "replace_structured", "value": [1]}]}))
    }
    let ops = &["replace", "replace_structured"];
    for (sends_data, granted, hook) in [
        (false, &["vault"][..], hide as Hooked),
        (true, &[][..], hide),
        (true, &["vault"][..], array),
    ] {
        let providers = Providers::new(&[("vault", Some(hook))]);
        for on_unavailable in ["pass", "refuse"] {
            let hooks = hooks(vec![reader("vault", ops, on_unavailable)], granted);
            let (verdict, done, reply) =
                run_with(&hooks, &providers, with_data(), false, sends_data).await;
            let (_, request) = providers.asked().pop().unwrap();
            assert_eq!(request.get("structured").is_some(), sends_data);
            assert!(request.get("structured_omitted").is_none());
            assert!(done.changes.is_empty());
            assert_eq!(done.unavailable.len(), 1);
            if on_unavailable == "refuse" {
                assert!(matches!(verdict, Verdict::Withheld(_)), "{verdict:?}");
            } else {
                assert_eq!(verdict, Verdict::Answered);
                assert_eq!(reply.finish(with_data(), None, None).0, with_data());
            }
        }
    }
}
