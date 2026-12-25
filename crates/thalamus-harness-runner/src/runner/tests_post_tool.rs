//! The `post_tool` hooks of a plan tool call through the lane every host uses, for each way a
//! provider's result can come in: the hook sees all of the text, the model gets what is left
//! of it after the hook and the cut, and nothing from before the hook is kept anywhere.
use super::stand_in::owner;
use super::tests_pre_tool::{written, Rig, KEY};
use super::*;
use crate::head_tools::ToolOp;
use crate::native_tools::Outcome;

use cortexkit_role_llm_runner::tool_result_limit::{cut_note, ResultCut, HOOK_BLOCKS_MAX_BYTES};
use cortexkit_role_tool_provider::late_results::LateEntry;
use std::sync::Arc;
use std::time::Duration;
use store::tool_call_records::CallState;

mod saved_output;

/// What a provider that hides secrets is there for. No twelve characters of it occur in any
/// other text here, so half of it is found as surely as all of it.
const SECRET: &str = "no-Q7vWz2LrT9xKc4NmB8yHd3FgJ6pRs5aUeXo1ViGwDtMhZqCnYbKf";
const HIDDEN: &str = "[hidden]";
/// Where the shared limit cuts a result of one long line.
const LIMIT: usize = 51_200;

/// How a provider's result comes in.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// The provider answers the request, in the present form.
    Direct,
    /// The same in the older form, an `output` string.
    Older,
    /// The provider holds the call and gives the result later.
    Held,
    /// The call's route closes under it, and the provider gives the result it kept.
    Custody,
    /// The call is handed back for the person's message, and its result becomes a notice.
    HandedBack,
    /// What a tool that was handed back had to say so far.
    Interim,
    /// The provider refuses the call with a long message.
    Refusal,
    /// A held call is stopped, and the provider answers the withdrawal with the result.
    Withdrawn,
    /// The host gave the call no durable key.
    Unkeyed,
}

const WAYS: [Way; 9] = [
    Way::Direct,
    Way::Older,
    Way::Held,
    Way::Custody,
    Way::HandedBack,
    Way::Interim,
    Way::Refusal,
    Way::Withdrawn,
    Way::Unkeyed,
];

fn hooked(ops: &[&str], on_unavailable: &str) -> Value {
    json!({"provider": "rules", "params": {}, "subscriptions": [{"hook": "post_tool",
        "ops": ops, "tools": ["bash"], "on_unavailable": on_unavailable, "budget_ms": 20_000}]})
}

/// One line of 60,000 bytes with the secret across the place where the runner cuts.
fn across_the_cut() -> String {
    let before = "x".repeat(LIMIT - SECRET.len() / 2);
    let after = "y".repeat(60_000 - before.len() - SECRET.len());
    [&*before, SECRET, &after].concat()
}

/// A provider that hides the secret where it sees all of it.
fn hides(request: &Value) -> Option<Value> {
    let blocks = request["blocks"].as_array().unwrap().iter().enumerate();
    let ops: Vec<Value> = blocks
        .filter_map(|(at, block)| {
            let text = block.as_str().unwrap();
            text.contains(SECRET).then(
                || json!({"op": "replace", "block": at, "value": text.replace(SECRET, HIDDEN)}),
            )
        })
        .collect();
    Some(json!({"answer": "ops", "ops": ops}))
}

fn passes(_: &Value) -> Option<Value> {
    Some(json!({"answer": "pass"}))
}

/// `text` as a result, which programs get once more beside the model's part. A result as long
/// as the one over the hook bound has no room for that.
fn text_result(text: &str) -> Value {
    if text.len() > 1_000_000 {
        return json!({"content": [{"type": "text", "text": text}]});
    }
    json!({"content": [{"type": "text", "text": text}],
        "structuredContent": {"full": text}})
}

async fn until<T>(what: &str, mut found: impl FnMut() -> Option<T>) -> T {
    for _ in 0..1_500 {
        if let Some(found) = found() {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what}");
}

/// The first text in `value` that contains `mark`.
fn text_with(value: &Value, mark: &str) -> Option<String> {
    match value {
        Value::String(text) => text.contains(mark).then(|| text.clone()),
        Value::Array(items) => items.iter().find_map(|item| text_with(item, mark)),
        Value::Object(members) => members.values().find_map(|item| text_with(item, mark)),
        _ => None,
    }
}

impl Rig {
    /// A session whose plan names `items`, with the user's grant for `rules` to replace the
    /// results of `bash`, and a provider prepared for `way`.
    async fn results(items: Vec<Value>, way: Way) -> Self {
        Self::results_of(items, way, |_, _| {}).await
    }

    /// The same with `change` made to the plan first.
    async fn results_of(
        items: Vec<Value>,
        way: Way,
        change: impl FnOnce(&super::stand_in::Fixture, &mut Value),
    ) -> Self {
        crate::head_tools::set_thread_wait_slice_for_test(Duration::from_millis(300));
        Self::with(items, |f, plan| {
            change(f, plan);
            plan["user_grants"] =
                json!([{"module": "rules", "hook": "post_tool", "tools": ["bash"]}]);
            let bash = ("aft".to_owned(), "bash".to_owned());
            let late = f.provider.late_results.lock();
            late.unwrap().insert("aft".into());
            if way != Way::Older {
                let mut formats = f.provider.result_formats.lock().unwrap();
                formats.insert(bash.clone(), "tool-result/v1".into());
            }
            if way == Way::Custody {
                let mut custody = f.provider.reply_custody.lock().unwrap();
                custody.insert("aft".into());
            }
            if matches!(way, Way::HandedBack | Way::Interim) {
                f.provider.call_yield.lock().unwrap().insert("aft".into());
                let tools = &mut plan["composition"]["providers"][0]["tools"];
                for tool in tools.as_array_mut().unwrap() {
                    if tool["name"] == "bash" {
                        let tags = tool["capabilities"].as_array_mut().unwrap();
                        tags.push(json!("call.yield/v1"));
                        tags.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
                    }
                }
                let digest = cortexkit_role_tool_provider::catalog::composition_digest;
                plan["composition_digest"] = json!(digest(&plan["composition"]).unwrap());
                plan["senders"] = json!([
                    cortexkit_role_llm_runner::delivery_order::PlanSender::new("aft")
                        .with_idle_start()
                ]);
            }
        })
        .await
    }

    fn hook(&self, hook: impl Fn(&Value) -> Option<Value> + Send + Sync + 'static) {
        *self.mc.result_hook.lock().unwrap() = Some(Arc::new(hook));
    }

    /// The provider's late-results feed holds `result` for the call.
    fn give_late(&self, event: &str, result: Value) {
        let session = self.f.runner.session(&self.reference).unwrap().unwrap();
        let scope = session.launch.scope.unwrap();
        let subc_protocol::Principal::Reserved { module_id } = &scope.owner else {
            panic!("{scope:?}");
        };
        let entry = LateEntry::new(
            "result",
            format!("reserved:{module_id}"),
            &scope.scope_ref,
            scope.epoch,
            format!("reserved:{}", crate::MODULE_ID),
            KEY,
            event,
            1,
        )
        .with_result(result);
        let entry = serde_json::to_value(entry).unwrap();
        self.f.provider.late.lock().unwrap().push(entry);
    }

    fn script(&self, reply: Value) {
        let mut replies = self.f.provider.tool_replies.lock().unwrap();
        replies.insert(("aft".into(), "bash".into()), reply);
    }

    async fn until_state(&self, state: CallState) {
        until("the call never got there", || {
            self.record().filter(|record| record.state == state)
        })
        .await;
    }

    /// Let the tool answer `text` in `way`, and return what the model gets of it: the text of
    /// the call's result, of its refusal, or of the notice.
    async fn arrives(&self, way: Way, text: &str) -> String {
        let held = json!({"content": [{"type": "text", "text": "waiting"}],
            "held": {"reason": "consent"}});
        let provider = &self.f.provider;
        let bash = ("aft".to_owned(), "bash".to_owned());
        let result = |answer: &Value| {
            let outcome = &answer["result"];
            let parts = outcome["result"]["content"].as_array();
            match parts {
                Some(parts) => parts
                    .iter()
                    .map(|part| part["text"].as_str().unwrap())
                    .collect(),
                None => outcome["result"]["output"]
                    .as_str()
                    .or(outcome["message"].as_str())
                    .unwrap_or_else(|| panic!("{answer}"))
                    .to_owned(),
            }
        };
        match way {
            Way::Direct => {
                self.script(text_result(text));
                result(&self.settled().await)
            }
            Way::Older => {
                self.script(json!({"output": text, "structuredContent": {"full": text}}));
                result(&self.settled().await)
            }
            Way::Unkeyed => {
                self.script(text_result(text));
                let mut request = written();
                request.as_object_mut().unwrap().remove("call_key");
                result(&self.settle(request).await)
            }
            Way::Refusal => {
                let refusal = Outcome::ProviderError {
                    code: "command_failed".into(),
                    message: text.to_owned(),
                    detail: json!({"stderr": text}),
                };
                provider
                    .tool_refusals
                    .lock()
                    .unwrap()
                    .insert(bash, [refusal].into());
                result(&self.settled().await)
            }
            Way::Held => {
                self.script(held);
                let later = async {
                    self.until_state(CallState::Held).await;
                    self.give_late("late", text_result(text));
                };
                let (answer, ()) = tokio::join!(self.settled(), later);
                result(&answer)
            }
            Way::Custody => {
                self.script(held);
                let lost = Outcome::unknown_with_route_end(
                    "provider_route_closed",
                    json!({"cause": "route_closed"}),
                    Some(subc_client_rs::consumer::RouteEndReason::Daemon(
                        subc_client_rs::RouteCloseReason::Restart,
                    )),
                );
                provider
                    .tool_errors
                    .lock()
                    .unwrap()
                    .insert(bash.clone(), [lost].into());
                provider
                    .custody_results
                    .lock()
                    .unwrap()
                    .insert(bash, text_result(text));
                let later = async {
                    until("the call never kept running", || {
                        (!provider.custody_running.lock().unwrap().is_empty()).then_some(())
                    })
                    .await;
                    provider.finish_custody_calls();
                };
                let (answer, ()) = tokio::join!(self.settled(), later);
                result(&answer)
            }
            Way::Withdrawn => {
                self.script(held);
                let reply = json!({"answer": "completed", "result_retained": true,
                    "result": text_result(text)});
                provider
                    .withdraw_replies
                    .lock()
                    .unwrap()
                    .insert("aft".into(), [Ok(reply)].into());
                let stop = async {
                    self.until_state(CallState::Held).await;
                    let stopped = self.ask(ToolOp::Cancel, written()).await;
                    assert_eq!(stopped, Ok(json!({"accepted": true})));
                };
                let (answer, ()) = tokio::join!(self.settled(), stop);
                result(&answer)
            }
            Way::HandedBack | Way::Interim => {
                let interim = if way == Way::Interim { text } else { "so far" };
                self.script(text_result("never"));
                let mut yielded = text_result(interim);
                yielded["held"] = json!({"reason": "running", "yielded": true});
                provider.yield_replies.lock().unwrap().insert(bash, yielded);
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                *provider.tool_gate.lock().unwrap() = Some(gate);
                let yields = async {
                    until("the call never went out", || {
                        (!self.sent("aft").is_empty()).then_some(())
                    })
                    .await;
                    let session = self.f.runner.session(&self.reference).unwrap().unwrap();
                    let plans = self.f.runner.plan_provider().unwrap();
                    crate::native_tools::hand_back(
                        &plans,
                        &session.host.unwrap().id.0,
                        crate::native_tools::PERSON_MESSAGE,
                    )
                    .await
                    .unwrap();
                };
                let (answer, ()) = tokio::join!(self.settled(), yields);
                if way == Way::Interim {
                    return result(&answer);
                }
                assert!(result(&answer).contains("so far") || result(&answer) == "short");
                self.give_late("finished", text_result(text));
                self.notice().await
            }
        }
    }

    /// The text of the notice that the handed-back call's result became.
    async fn notice(&self) -> String {
        until("the result never became a notice", || {
            let sends: Vec<Value> = self
                .f
                .runner
                .store
                .read(&self.reference, |tx| tx.sends())
                .unwrap();
            let rows = json!(self.f.host.session(|session| session.rows.clone()));
            text_with(&json!([sends, rows]), "[HANDED-BACK CALL FINISHED]")
        })
        .await
    }

    /// Fail if any part of the secret is in the store's files, whatever table, free page or
    /// log frame holds it, in anything a reader gets, or in what the provider's hook left.
    async fn holds_no_piece_of_the_secret(&self, what: &str) {
        let found = |bytes: &[u8]| {
            let text = String::from_utf8_lossy(bytes);
            let mut pieces = SECRET.as_bytes().windows(12);
            pieces.any(|piece| text.contains(std::str::from_utf8(piece).unwrap()))
        };
        let held = crate::test_seams::holds_a_piece(&self.f.store, SECRET);
        assert_eq!(held, None, "{what}");
        let reads = [
            ("session.read", json!({"include_display_facts": true})),
            ("session.history", json!({"limit": 50})),
            ("session.history", json!({"limit": 50, "form": "display"})),
        ];
        for (op, params) in reads {
            let page = self.read(op, params).await;
            assert!(!found(page.to_string().as_bytes()), "{what}: in {op}");
        }
        let events = store_events(self);
        assert!(!found(events.as_bytes()), "{what}: in the events");
    }

    /// The host stores the result it was given, as it does before its next request.
    async fn host_stores(&self, text: &str) {
        self.store_reply(json!({"status": "completed",
            "content": [{"type": "text", "text": text}]}))
            .await;
    }
}

fn store_events(rig: &Rig) -> String {
    let events = rig.f.runner.store.events_after(&rig.reference, None, 500);
    let events = events.unwrap().into_iter().map(|(_, event)| event);
    json!(events.collect::<Vec<_>>()).to_string()
}

fn note_in(text: &str) -> Option<&str> {
    let at = text.find("[The runner cut this result: ")?;
    let end = text[at..].find(']')?;
    Some(&text[at..=at + end])
}

/// Conformance 1 and 6: a secret across the place of the cut. The provider sees all of it and
/// replaces it, and no piece of it is stored, read, told or given to the model. If the cut came
/// first, the provider would not recognise the half it got.
#[tokio::test]
async fn no_piece_of_a_secret_across_the_cut_is_kept_however_the_result_comes_in() {
    for way in WAYS {
        let log = crate::native_tools::test_log::Log::default();
        let _logging = log.enter();
        let rig = Rig::results(vec![hooked(&["replace"], "refuse")], way).await;
        rig.hook(hides);
        let whole = across_the_cut();
        let got = rig.arrives(way, &whole).await;
        assert!(
            got.contains(HIDDEN),
            "{way:?}: {}",
            &got[..200.min(got.len())]
        );
        assert!(note_in(&got).is_some(), "{way:?}: the rest was not cut");
        for piece in SECRET.as_bytes().windows(12) {
            let piece = std::str::from_utf8(piece).unwrap();
            assert!(!got.contains(piece), "{way:?}: the model gets {piece}");
        }
        let asked = rig.hooks();
        let asked = asked.last().unwrap();
        assert_eq!(asked["blocks"], json!([whole]), "{way:?}");
        assert!(asked.get("cut").is_none(), "{way:?}");
        assert_eq!(asked["tool"], "bash");
        assert_eq!(asked["tool_call_id"], "call_1");
        assert_eq!(asked["is_error"], way == Way::Refusal);
        if way != Way::Unkeyed {
            assert_eq!(
                (&asked["step_id"], &asked["call_key"]),
                (&json!("msg_a"), &json!(KEY))
            );
            rig.host_stores(&got).await;
        }
        let what = format!("{way:?}");
        rig.holds_no_piece_of_the_secret(&what).await;
        for line in log.events("") {
            let line = line.to_string();
            assert!(!line.contains(&SECRET[..12]), "{way:?}: logged {line}");
        }
    }
}

/// The same for a provider that also reads the result's data: it sees the data whole and
/// replaces it, and programs find what it made of it.
#[tokio::test]
async fn no_piece_of_a_secret_in_the_data_is_kept_however_the_result_comes_in() {
    fn hides_both(request: &Value) -> Option<Value> {
        let mut answer = hides(request).unwrap();
        if let Some(data) = request.get("structured") {
            let full = data["full"].as_str().unwrap().replace(SECRET, HIDDEN);
            let data = json!({"op": "replace_structured", "value": {"full": full}});
            answer["ops"].as_array_mut().unwrap().push(data);
        }
        Some(answer)
    }
    let mut reader = hooked(&["replace", "replace_structured"], "refuse");
    reader["subscriptions"][0]["reads_structured"] = json!(true);
    for way in WAYS {
        let rig = Rig::results(vec![reader.clone()], way).await;
        rig.hook(hides_both);
        let whole = across_the_cut();
        let got = rig.arrives(way, &whole).await;
        assert!(got.contains(HIDDEN) && !got.contains("\"full\""), "{way:?}");
        let asked = rig.hooks();
        let asked = asked.last().unwrap();
        assert_eq!(asked["blocks"], json!([whole]), "{way:?}");
        if way == Way::Refusal {
            assert!(asked.get("structured").is_none());
        } else {
            assert_eq!(asked["structured"], json!({"full": whole}), "{way:?}");
        }
        if !matches!(way, Way::Refusal | Way::HandedBack | Way::Unkeyed) {
            let outcome = rig.record().unwrap().outcome.unwrap();
            let clean = whole.replace(SECRET, HIDDEN);
            assert_eq!(
                outcome["result"]["structuredContent"],
                json!({"full": clean}),
                "{way:?}"
            );
        }
        rig.holds_no_piece_of_the_secret(&format!("{way:?}")).await;
    }
}

/// Conformance 2: what a provider adds is there, whole, before the runner's note, and the note
/// counts the tool's text alone.
#[tokio::test]
async fn a_line_added_to_a_cut_result_stays_and_is_not_counted() {
    let text = "0123456789abcde\n".repeat(4_000);
    for way in WAYS {
        let rig = Rig::results(vec![hooked(&["append"], "refuse")], way).await;
        rig.hook(|_| {
            Some(json!({"answer": "ops", "ops": [
                {"op": "append", "block": 0, "text": "[checked by rules]"}]}))
        });
        // A notice puts a line break between the parts of a result.
        let got = rig.arrives(way, &text).await;
        let got = got.replace("\n\n[The runner", "\n[The runner");
        let kept = got.matches("0123456789abcde\n").count();
        let omitted = ResultCut::new(4_000 - kept, text.len() - kept * 16);
        let expected = format!(
            "0123456789abcde\n[checked by rules]\n{}",
            cut_note(&omitted)
        );
        assert!(got.contains(&expected), "{way:?}: {:?}", note_in(&got));
        assert!(kept * 16 <= LIMIT, "{way:?}");
        // Without the hook the same is kept.
        let plain = Rig::results(vec![], way).await;
        let without = plain.arrives(way, &text).await;
        assert_eq!(note_in(&without), note_in(&got), "{way:?}");
        assert!(plain.hooks().is_empty());
    }
}

/// Conformance 3: a replacement within the limits leaves no note and no counts.
#[tokio::test]
async fn a_result_replaced_by_a_short_one_is_not_cut() {
    for way in WAYS {
        let rig = Rig::results(vec![hooked(&["replace"], "refuse")], way).await;
        rig.hook(|_| {
            Some(json!({"answer": "ops", "ops": [
                {"op": "replace", "block": 0, "value": "short"}]}))
        });
        let got = rig.arrives(way, &across_the_cut()).await;
        assert!(
            got.contains("short") && !got.contains("xxx"),
            "{way:?}: {got}"
        );
        assert_eq!(note_in(&got), None, "{way:?}");
        if way != Way::Unkeyed {
            let store = &rig.f.runner.store;
            let cut = store.snapshot(&rig.reference, |tx| tx.result_cut(KEY));
            assert_eq!(cut.unwrap(), None, "{way:?}");
        }
    }
}

/// Conformance 4: a result over what fits into a hook call. The provider gets at most that
/// much and is told what is missing; the note counts what is missing of the whole result.
#[tokio::test]
async fn a_result_over_the_hook_bound_reaches_the_hook_in_part_and_is_counted_whole() {
    let line = "0123456789abcd\n";
    let text = line.repeat(100_000);
    for way in WAYS {
        let rig = Rig::results(vec![hooked(&["append"], "refuse")], way).await;
        rig.hook(passes);
        let got = rig.arrives(way, &text).await;
        let asked = rig.hooks();
        let asked = asked.last();
        let asked = asked.unwrap_or_else(|| panic!("{way:?}: {}", &got[..got.len().min(300)]));
        let sent = asked["blocks"].to_string().len();
        assert!(sent <= HOOK_BLOCKS_MAX_BYTES, "{way:?}: {sent}");
        assert!(sent > HOOK_BLOCKS_MAX_BYTES - 20, "{way:?}: {sent}");
        let seen = asked["blocks"][0].as_str().unwrap().len();
        assert_eq!(
            asked["cut"],
            json!({"lines_omitted": 100_000 - seen / 15, "bytes_omitted": text.len() - seen}),
            "{way:?}"
        );
        let kept = got.matches(line).count();
        let omitted = ResultCut::new(100_000 - kept, text.len() - kept * 15);
        assert_eq!(note_in(&got), Some(&*cut_note(&omitted)), "{way:?}");
    }
}

/// Conformance 5: a provider that doesn't answer. Under `pass` the model gets what it would
/// have got without the hook; under `refuse` it gets nothing of the result, and nor does the
/// store.
#[tokio::test]
async fn an_unavailable_hook_leaves_the_result_as_without_it_or_withholds_it() {
    for way in WAYS {
        let text = across_the_cut();
        let passing = Rig::results(vec![hooked(&["replace"], "pass")], way).await;
        let plain = Rig::results(vec![], way).await;
        assert_eq!(
            passing.arrives(way, &text).await,
            plain.arrives(way, &text).await,
            "{way:?}"
        );
        assert_eq!(
            passing.hooks().len(),
            if way == Way::HandedBack { 2 } else { 1 }
        );

        let refusing = Rig::results(vec![hooked(&["replace"], "refuse")], way).await;
        // The interim content of a call that is handed back goes through on its own.
        let interim = way == Way::HandedBack;
        refusing.hook(move |request| {
            (interim && request["blocks"] == json!(["so far"])).then(|| json!({"answer": "pass"}))
        });
        let got = refusing.arrives(way, &text).await;
        let said = match way {
            Way::Interim => "the tool is still running, and its interim result was withheld",
            Way::Refusal => "the tool answered with an error, and the error's text was withheld",
            _ => "the tool was executed, and its result was withheld",
        };
        let said = format!("post_tool_unavailable: rules; {said}");
        assert!(got.contains(&said), "{way:?}: {got}");
        let what = format!("withheld, {way:?}");
        refusing.holds_no_piece_of_the_secret(&what).await;
        if matches!(way, Way::Direct | Way::Older | Way::Held | Way::Custody) {
            let outcome = refusing.record().unwrap().outcome.unwrap();
            assert_eq!(
                outcome["result"],
                json!({"content": [{"type": "text", "text": said}], "isError": true,
                    "errorCode": "post_tool_unavailable"}),
                "{way:?}"
            );
        }
    }
}

/// Conformance 7: the module restarts between the tool's answer and the hook's. Nothing of the
/// answer is stored then. The next instance asks the provider for the reply it kept and asks
/// the hook again.
#[tokio::test]
async fn a_restart_while_a_hook_is_out_asks_the_provider_and_the_hook_again() {
    for way in [Way::Direct, Way::Held, Way::HandedBack] {
        let mut rig = Rig::results(vec![hooked(&["replace"], "refuse")], way).await;
        rig.hook(hides);
        let text = across_the_cut();
        // Kept to the end: the first instance's hook must not answer after all.
        let release = {
            let mut arriving = Box::pin(rig.arrives(way, &text));
            if way == Way::HandedBack {
                // The interim content passes the hook first; the final result is held up.
                tokio::select! {
                    got = &mut arriving => panic!("{way:?}: answered {got}"),
                    _ = until("the call was never handed back", || {
                        (!rig.f.runner.waiting_notices().unwrap().is_empty()).then_some(())
                    }) => {}
                }
            }
            let (arrived, release) = rig.hold_hook();
            if way == Way::HandedBack {
                rig.give_late("finished", text_result(&text));
            }
            tokio::select! {
                got = &mut arriving => panic!("{way:?}: answered {got}"),
                asked = arrived => asked.unwrap(),
            }
            release
        };
        let asked = rig.hooks().len();
        let what = format!("while the hook is out, {way:?}");
        rig.holds_no_piece_of_the_secret(&what).await;
        let state = rig.record().unwrap().state;
        assert_eq!(
            state,
            match way {
                Way::Direct => CallState::Dispatched,
                Way::Held => CallState::Held,
                _ => CallState::Done,
            }
        );
        if way == Way::Direct {
            // What the provider kept of the reply it had given.
            rig.give_late("custody", text_result(&text));
        }
        rig.restart();
        rig.tools.resume();
        let got = if way == Way::HandedBack {
            rig.notice().await
        } else {
            let answer = rig.settled().await;
            text_with(&answer, HIDDEN).unwrap_or_else(|| panic!("{way:?}: {answer}"))
        };
        assert!(got.contains(HIDDEN), "{way:?}");
        assert_eq!(rig.hooks().len(), asked + 1, "{way:?}");
        assert_eq!(rig.sent("aft").len(), 1, "{way:?}: the tool ran again");
        let what = format!("after the restart, {way:?}");
        rig.holds_no_piece_of_the_secret(&what).await;
        drop(release);
    }
}

/// The same when the provider kept nothing: the call may have run, says so, and isn't sent
/// again.
#[tokio::test]
async fn a_restart_while_a_hook_is_out_loses_a_reply_the_provider_did_not_keep() {
    let mut rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    let (arrived, release) = rig.hold_hook();
    tokio::select! {
        got = rig.arrives(Way::Direct, SECRET) => panic!("{got}"),
        asked = arrived => asked.unwrap(),
    }
    // The time in which the provider may still give the reply runs out.
    let store = &rig.f.runner.store;
    let out = |tx: &mut store::Tx<'_>| tx.set_tool_call_deadline(KEY, crate::now().0 + 1_000);
    store.write(&rig.reference, out).unwrap();
    rig.restart();
    rig.tools.resume();
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!((rig.hooks().len(), rig.sent("aft").len()), (1, 1));
    rig.holds_no_piece_of_the_secret("a lost reply").await;
    drop(release);
}

/// The provider also gives the copy it keeps of a result it answered directly. Its hooks have
/// seen that result, so nobody is asked again and the copy is not stored.
#[tokio::test]
async fn the_kept_copy_of_an_answered_call_is_not_stored() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    let text = across_the_cut();
    let got = rig.arrives(Way::Direct, &text).await;
    rig.give_late("custody", text_result(&text));
    rig.read_feed().await;
    assert_eq!(rig.acknowledged().await, 1);
    rig.holds_no_piece_of_the_secret("the kept copy").await;
    rig.host_stores(&got).await;
    assert_eq!(rig.hooks().len(), 1);
}

impl Rig {
    /// Have the provider's feed read now.
    async fn read_feed(&self) {
        let session = self.f.runner.session(&self.reference).unwrap().unwrap();
        let source = Arc::new(crate::native_tools::RouteSource::opening(
            self.f.runner.plan_provider().unwrap(),
            "aft",
            &self.native,
            Some(&session.session_bind()),
            session.launch.scope.unwrap(),
        ));
        let ledger = &self.f.ledger;
        let limit = Duration::from_secs(10);
        crate::native_tools::read_late_once(ledger, "aft", source, limit).await;
    }

    /// The end of the feed that the provider was told it may let go of.
    async fn acknowledged(&self) -> u64 {
        until("nothing was acknowledged", || self.last_ack()).await
    }

    fn last_ack(&self) -> Option<u64> {
        let requests = self.f.provider.requests.lock().unwrap();
        requests
            .iter()
            .rev()
            .find(|(_, body)| body["name"] == "late_results.ack")
            .and_then(|(_, body)| body["arguments"]["through"]["seq"].as_u64())
    }
}

/// Two calls of one provider whose results come on one feed. One's hook is slow: its result is
/// neither stored nor acknowledged meanwhile, and the other's doesn't wait for it.
#[tokio::test]
async fn a_slow_hook_keeps_only_its_own_result_waiting() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Held).await;
    rig.hook(hides);
    let (arrived, release) = rig.hold_hook();
    let slow = rig.arrives(Way::Held, SECRET);
    let other = async {
        arrived.await.unwrap();
        // The other call's plan has no such hooks: its result is stored as it comes.
        let entry = {
            let late = rig.f.provider.late.lock().unwrap();
            let mut entry = late[0].clone();
            entry["call_key"] = json!("msg_other/call_9");
            entry["event_id"] = json!("other");
            entry["result"] = text_result("not hooked");
            entry
        };
        rig.f.provider.late.lock().unwrap().push(entry);
        let started = tokio::time::Instant::now();
        rig.read_feed().await;
        until("the other call's result never came", || {
            let ledger = rig.f.ledger.lock().unwrap();
            let stored = ledger.late_entries("aft", "msg_other/call_9").unwrap();
            (stored.len() == 1).then_some(())
        })
        .await;
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(rig.last_ack(), None, "the slow call's result was let go of");
        rig.holds_no_piece_of_the_secret("a slow hook").await;
        release.send(()).unwrap();
    };
    let (got, ()) = tokio::join!(slow, other);
    assert_eq!(got, HIDDEN);
    // The store caught up when the call was settled; the next read tells the provider.
    let caught_up = rig.f.ledger.lock().unwrap().late_cursor("aft").unwrap();
    assert!(caught_up.unwrap().contains(r#""seq":2"#));
    rig.read_feed().await;
    assert_eq!(rig.acknowledged().await, 2);
}

/// Results that the runner makes itself hold no tool's output: a call that a `pre_tool` hook
/// denied, a tool the plan doesn't have, and a call that didn't run.
#[tokio::test]
async fn results_the_runner_makes_itself_are_not_given_to_a_hook() {
    let mut item = hooked(&["append"], "refuse");
    item["subscriptions"]
        .as_array_mut()
        .unwrap()
        .push(json!({"hook": "pre_tool",
        "phase": "validate", "ops": [], "on_unavailable": "refuse", "budget_ms": 1_000}));
    let rig = Rig::results(vec![item], Way::Direct).await;
    rig.mc
        .phase_answers
        .lock()
        .unwrap()
        .insert("validate".into(), json!({"answer": "deny", "text": "no"}));
    let denied = rig.settled().await;
    assert_eq!(denied["result"]["result"]["content"][0]["text"], "no");
    let mut unknown = written();
    unknown["tool"] = json!("not-in-the-plan");
    unknown["call_key"] = json!("msg_a/call_2");
    let unknown = rig.settle(unknown).await;
    assert_eq!(unknown["result"]["code"], "tool_not_selected", "{unknown}");
    let hooks = rig.hooks();
    assert!(
        hooks.iter().all(|hook| hook["hook"] == "pre_tool"),
        "{hooks:?}"
    );
}

/// While a provider looks at a result, the session can be read and written, the time counts
/// into the call, and a stop ends it.
#[tokio::test]
async fn a_result_hook_holds_no_lock_counts_its_time_and_can_be_stopped() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    let (arrived, release) = rig.hold_hook();
    let meanwhile = async {
        arrived.await.unwrap();
        let work = async {
            drop(rig.f.runner.lock(&rig.reference).await);
            rig.read("session.read", json!({})).await;
            let write = |tx: &mut store::Tx<'_>| tx.put_transport(&tx.transport()?.1);
            rig.f.runner.store.write(&rig.reference, write).unwrap();
        };
        tokio::time::timeout(Duration::from_secs(10), work)
            .await
            .expect("the session is free while the hook is out");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let spent = rig.tools.check_time(&rig.reference, KEY);
        assert!(spent >= Duration::from_millis(300), "{spent:?}");
        // The call is out: a host only waits, it doesn't start the call anew.
        assert_eq!(
            rig.ask(ToolOp::Execute, written()).await,
            Ok(json!({"pending": true}))
        );
        let stopped = rig.ask(ToolOp::Cancel, written()).await;
        assert_eq!(stopped, Ok(json!({"accepted": true})));
    };
    rig.script(text_result(SECRET));
    let (answer, ()) = tokio::join!(rig.settled(), meanwhile);
    assert_eq!(answer["result"]["outcome"], "cancelled", "{answer}");
    let _ = release.send(());
    rig.holds_no_piece_of_the_secret("a stopped call").await;
}

/// The record names who changed the result or missed it, without any text of it.
#[tokio::test]
async fn the_record_names_the_providers_and_no_text() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    rig.arrives(Way::Direct, SECRET).await;
    let store = &rig.f.runner.store;
    let done = store.snapshot(&rig.reference, |tx| tx.post_tool_done(KEY));
    assert_eq!(
        serde_json::to_value(done.unwrap()).unwrap(),
        json!({"changes": [{"module": "rules", "op": "replace"}]})
    );
    // The members that repeat the text go with the replaced text.
    let outcome = rig.record().unwrap().outcome.unwrap();
    assert_eq!(
        outcome["result"],
        json!({"content": [{"type": "text", "text": HIDDEN}]})
    );
    // What a hook only adds to leaves the result's other members.
    let rig = Rig::results(vec![hooked(&["append"], "refuse")], Way::Direct).await;
    rig.hook(|_| {
        Some(json!({"answer": "ops", "ops": [{"op": "append", "block": 0, "text": "!"}]}))
    });
    rig.arrives(Way::Direct, "hi").await;
    let outcome = rig.record().unwrap().outcome.unwrap();
    assert_eq!(
        outcome["result"],
        json!({"content": [{"type": "text", "text": "hi!"}], "structuredContent": {"full": "hi"}})
    );
}

/// A plan's grants are frozen with it. A record that lost them, as after an older build wrote
/// it, takes the permission away and never gives it.
#[tokio::test]
async fn a_replace_needs_the_grant_in_the_sessions_record() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    let mut session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(session.user_grants.len(), 1);
    let mut stored = serde_json::to_value(&session).unwrap();
    assert_eq!(stored["user_grants"][0]["module"], "rules");
    stored.as_object_mut().unwrap().remove("user_grants");
    session = serde_json::from_value(stored).unwrap();
    let store = &rig.f.runner.store;
    store
        .write(&rig.reference, |tx| tx.put_session(&session, 1))
        .unwrap();
    let got = rig.arrives(Way::Direct, SECRET).await;
    assert!(got.starts_with("post_tool_unavailable: rules;"), "{got}");
    rig.holds_no_piece_of_the_secret("a lost grant").await;
}

#[tokio::test]
async fn malformed_grants_are_refused_at_admission() {
    let f = super::stand_in::fixture();
    for grants in [
        json!("rules"),
        json!([{"module": "rules", "hook": "later", "tools": []}]),
        json!([{"module": "rules", "hook": "post_tool"}]),
    ] {
        let mut plan = super::tests::worker_plan();
        plan["user_grants"] = grants.clone();
        let params = json!({"prompt": "go", "send_id": "a", "plan": plan});
        let sent = f.call(&owner(), "session.send", params).await;
        let refusal = sent.unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{grants}");
        assert_eq!(refusal.detail.unwrap()["field"], "plan.user_grants");
    }
}

/// Deleting a session also forgets what kept its results from being stored, so a copy that the
/// provider still gives afterwards is skipped.
#[tokio::test]
async fn a_late_copy_for_a_deleted_session_is_not_stored() {
    let rig = Rig::results(vec![hooked(&["replace"], "refuse")], Way::Direct).await;
    rig.hook(hides);
    rig.arrives(Way::Direct, SECRET).await;
    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| tx.retire_late_results(&[], 1))
        .unwrap();
    let delete = |conn: &rusqlite::Transaction<'_>| {
        conn.execute("DELETE FROM harness_runner_tool_call", [])?;
        let rows = "SELECT count(*) FROM harness_runner_post_tool";
        conn.query_row(rows, [], |row| row.get::<_, i64>(0))
    };
    let rows = rig.f.store.with_conn_fenced(|tx| delete(tx)).unwrap();
    assert_eq!(rows, 0, "the hooks go with the call's record");
    rig.give_late("custody", text_result(SECRET));
    rig.read_feed().await;
    assert_eq!(rig.acknowledged().await, 1);
    rig.holds_no_piece_of_the_secret("a deleted session").await;
}
