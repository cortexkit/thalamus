//! A Claude Code run's calls on `run.tool_calls`, and their keys and pins on reads and
//! display rows, from session files written as Claude Code writes them. A call's outcome
//! comes from the MCP gate's record of it while that record holds one, and otherwise from
//! the `tool_result` Claude Code stored. Each test that mirrors a published conformance
//! kit case names it.
use super::*;
use serde_json::json;
use store::tool_call_records::{CallState, ToolCallRecord};

/// A session file built a model step at a time, as Claude Code 2.1.318 writes one: each
/// reply as one row per block under its provider message id, each call's result as a user
/// row of its own with its permission decision, and each model request as a journal line
/// carrying the messages the request sent.
#[derive(Default)]
pub(super) struct Script {
    lines: Vec<String>,
    /// The last request's id, and how many messages it sent.
    request: Option<String>,
    sent: usize,
    /// Messages the next request sends after the last request's.
    pending: Vec<Value>,
    second: u8,
}

/// What one reply cost, as the provider reported it: input, cache reads, cache writes,
/// output, and the thinking tokens among the output when it says.
#[derive(Clone, Copy)]
pub(super) struct Spent(
    pub(super) u64,
    pub(super) u64,
    pub(super) u64,
    pub(super) u64,
    pub(super) Option<u64>,
);

pub(super) const SPENT: Spent = Spent(10, 0, 0, 2, None);

impl Script {
    fn tick(&mut self) -> String {
        self.second += 1;
        format!("2026-01-01T00:00:{:02}.000Z", self.second)
    }

    /// Claude Code sends a model request with what it holds now.
    fn send(&mut self) {
        let id = format!("request-{}", self.lines.len());
        let tail: Vec<&Value> = self.pending.iter().collect();
        self.lines
            .push(request(&id, self.request.as_deref(), self.sent, &tail));
        self.sent += self.pending.len();
        self.pending.clear();
        self.request = Some(id);
    }

    /// A person's prompt, and the request that sends it.
    pub(super) fn prompt(&mut self, user: &Value) -> &mut Self {
        let at = self.tick();
        self.lines
            .push(json!({"type":"user","timestamp":at,"message":user}).to_string());
        self.pending.push(user.clone());
        self.send();
        self
    }

    /// A reply `mid` of `blocks`; when it calls tools, the `results` (each `tool_result`
    /// block with the permission decision its row names) and the request carrying them.
    pub(super) fn reply(
        &mut self,
        mid: &str,
        blocks: Vec<Value>,
        results: Vec<(Value, Option<Value>)>,
        stop: &str,
        spent: Spent,
    ) -> &mut Self {
        let Spent(input, read, write, output, thinking) = spent;
        let mut usage = json!({"input_tokens":input,"cache_read_input_tokens":read,
            "cache_creation_input_tokens":write,"output_tokens":output});
        if let Some(thinking) = thinking {
            usage["output_tokens_details"] = json!({"thinking_tokens": thinking});
        }
        for block in &blocks {
            let at = self.tick();
            let mut row = json!({"type":"assistant","timestamp":at,
                "message":{"id":mid,"role":"assistant","model":"claude-haiku-5-5",
                    "content":[block],"stop_reason":stop,"usage":usage}});
            if results.is_empty() {
                row["requestRef"] = json!(self.request);
            }
            self.lines.push(row.to_string());
        }
        self.pending
            .push(json!({"role":"assistant","content":blocks}));
        if results.is_empty() {
            return self;
        }
        for (block, decision) in &results {
            let at = self.tick();
            let mut row = json!({"type":"user","timestamp":at,
                "message":{"role":"user","content":[block]}});
            if let Some(decision) = decision {
                row["permissionDecision"] = decision.clone();
            }
            self.lines.push(row.to_string());
        }
        let blocks: Vec<Value> = results.into_iter().map(|(block, _)| block).collect();
        self.pending.push(json!({"role":"user","content":blocks}));
        self.send();
        self
    }

    pub(super) fn text(&self) -> String {
        self.lines.join("\n") + "\n"
    }
}

pub(super) fn call(id: &str, input: Value) -> Value {
    json!({"type":"tool_use","id":id,"name":"echo","input":input})
}

pub(super) fn result(id: &str, content: &str, error: bool) -> Value {
    let mut block = json!({"type":"tool_result","tool_use_id":id,"content":content});
    if error {
        block["is_error"] = json!(true);
    }
    block
}

pub(super) fn accepted() -> Option<Value> {
    Some(json!({"decision":"accept","source":"config","reasonType":"rule","ruleSource":"cliArg"}))
}

pub(super) fn denied() -> Option<Value> {
    Some(json!({"decision":"deny","source":"config","reasonType":"rule","ruleSource":"cliArg"}))
}

pub(super) fn ok(id: &str, content: &str) -> (Value, Option<Value>) {
    (result(id, content, false), accepted())
}

const SUCCEEDED: &str =
    r#"{"outcome":"completed","result":{"content":[{"type":"text","text":"echoed"}]}}"#;
const FAILED: &str = r#"{"outcome":"provider_error","code":"boom","message":"the tool failed"}"#;

impl Rig {
    /// The gate wrote call `key`'s record before sending it to `aft`, under `pin`.
    fn dispatched(&self, key: &str, pin: &str) {
        self.recorded(key, pin, Value::Null);
    }

    /// The gate wrote call `key`'s record, which names the `pin` the tool was offered
    /// under, when a check of the plan refused the call: it was sent to no provider.
    fn denied_by_a_check(&self, key: &str, pin: &str) {
        self.recorded(key, pin, json!({"refused": "pre_tool_denied"}));
    }

    /// `pre_tool` is what the plan's checks did to the call, as the store holds it.
    fn recorded(&self, key: &str, pin: &str, pre_tool: Value) {
        let (_, id) = key.split_once('/').unwrap();
        let record = ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: id.into(),
            incarnation: "this".into(),
            provider: "aft".into(),
            tool: "echo".into(),
            schema_pin: pin.into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: Some("mutating".into()),
            scope: "{}".into(),
            deadline_at: u64::MAX,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: serde_json::from_value(pre_tool).unwrap(),
        };
        assert!(self
            .runner
            .record_tool_call(&self.reference(), &record)
            .unwrap());
    }

    /// Call `key` ended as `outcome` says.
    fn settled(&self, key: &str, outcome: &str) {
        let outcome: Value = serde_json::from_str(outcome).unwrap();
        assert!(self
            .runner
            .settle_tool_call(&self.reference(), key, "this", 1, &outcome)
            .unwrap());
    }

    /// A request the runner refuses, and its refusal.
    async fn refused(&self, method: &str, params: Value) -> Refusal {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        match self.runner.dispatch(&self.binding, &body).await {
            Ok(reply) => panic!("{method} answered {reply}"),
            Err(refusal) => refusal,
        }
    }

    /// Every call `run.tool_calls` lists for `run`, `limit` at a time, as a caller pages
    /// through them: each page of the run, at most `limit` long, a cursor after each page
    /// but the last.
    async fn listed(&self, run: &str, limit: u64) -> Vec<Value> {
        let mut calls = Vec::new();
        let mut params = json!({"run_id": run, "limit": limit});
        loop {
            let page = self.call("run.tool_calls", params.clone()).await;
            assert_eq!(page["run_id"], run, "{page}");
            let listed = page["calls"].as_array().unwrap();
            assert!(listed.len() as u64 <= limit, "{page}");
            calls.extend(listed.iter().cloned());
            match page["next"].as_str() {
                Some(next) => {
                    assert!(!listed.is_empty(), "a cursor after an empty page: {page}");
                    params["after"] = json!(next);
                }
                None => return calls,
            }
        }
    }

    /// The display facts read and the display history, for the calls they show.
    async fn display(&self) -> (Value, Value) {
        let facts = self
            .call(
                "session.read",
                json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
            )
            .await;
        let display = self
            .call("session.history", json!({"form": "display", "limit": 50}))
            .await;
        (facts, display)
    }
}

/// Each call's `(call_key, schema_pin)` on the display facts' tool times and on the
/// display rows' tool call parts, which must agree, by `tool_use` id and message.
async fn shown(rig: &Rig) -> Vec<(String, Value, Value)> {
    let (facts, display) = rig.display().await;
    let mut times = Vec::new();
    for entry in facts["messages"].as_array().unwrap() {
        for time in entry["tool_times"].as_array().into_iter().flatten() {
            times.push((
                time["tool_call_id"].as_str().unwrap().to_owned(),
                time["call_key"].clone(),
                time["schema_pin"].clone(),
            ));
        }
    }
    let mut parts = Vec::new();
    for entry in display["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part["type"] == "tool_call" {
                parts.push((
                    part["tool_call_id"].as_str().unwrap().to_owned(),
                    part["call_key"].clone(),
                    part["schema_pin"].clone(),
                ));
            }
        }
    }
    assert_eq!(times, parts, "display facts and display rows disagree");
    times
}

/// The run that owns the turn `user` starts, ended, under `run_id`.
fn ended_turn(rig: &Rig, user: &Value, run_id: &str) -> String {
    own_turn(rig, user, run_id);
    run_id.to_owned()
}

#[tokio::test]
async fn claude_code_lists_a_pending_plan_removal_as_refused() {
    let user = says("user", "call the removed tool");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_removed",
        vec![call("removed", json!({"marker": "try"}))],
        vec![(
            result(
                "removed",
                "Tool \"echo\" is no longer available. Do not call it.",
                true,
            ),
            accepted(),
        )],
        "tool_use",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "removed-tool-run");
    rig.catch_up().await;
    let calls = rig.listed(&run, 50).await;
    let refused = &calls[0];
    assert_eq!(refused["outcome"], "refused", "{calls:?}");
    assert!(refused.get("dispatched_to").is_none(), "{refused}");
    assert!(refused["result_ordinal"].is_u64(), "{refused}");
}

/// Kit case `run_tool_calls_listed_in_dispatch_order`: a run's calls are listed once
/// each, in the order the model asked for them across its steps, a call id used again in
/// a later step included, with their arguments, names, outcomes, the module they went to
/// and the size of their stored results, each under its own key; the message at each
/// call's ordinal is the one asking for it, and its result is in the message at its
/// result ordinal. Paging one at a time gives the same list.
#[tokio::test]
async fn a_runs_calls_are_listed_once_each_in_the_order_asked() {
    let user = says("user", "list the calls");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_first",
            vec![
                call("listed-b", json!({"marker": "B1"})),
                call("listed-a", json!({"marker": "A1"})),
            ],
            vec![ok("listed-b", "echo B1"), ok("listed-a", "echo A1")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_second",
            vec![call("listed-b", json!({"marker": "B2"}))],
            vec![ok("listed-b", "echo B2")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_last",
            vec![json!({"type":"text","text":"listed"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "listing-run");
    let keys = [
        "msg_first/listed-b",
        "msg_first/listed-a",
        "msg_second/listed-b",
    ];
    for key in keys {
        rig.dispatched(key, "tp1:echo:digest:mutating");
        rig.settled(key, SUCCEEDED);
    }
    rig.catch_up().await;
    let listed = rig.listed(&run, 1).await;
    assert_eq!(listed, rig.listed(&run, 50).await, "paged as listed whole");
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    let message_at = |ordinal: &Value| {
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["ordinal"] == *ordinal)
            .unwrap_or_else(|| panic!("no message at {ordinal}: {read}"))["message"]
            .clone()
    };
    let expected = [
        ("listed-b", "B1", keys[0], 0),
        ("listed-a", "A1", keys[1], 1),
        ("listed-b", "B2", keys[2], 0),
    ];
    assert_eq!(listed.len(), expected.len(), "{listed:?}");
    for (call, (id, marker, key, position)) in listed.iter().zip(expected) {
        assert_eq!(call["tool_call_id"], id, "{call}");
        assert_eq!(call["name"], "echo", "{call}");
        assert_eq!(call["args"], json!({"marker": marker}), "{call}");
        assert_eq!(call["outcome"], "succeeded", "{call}");
        assert_eq!(call["call_key"], key, "{call}");
        assert_eq!(call["position"], position, "{call}");
        assert_eq!(call["dispatched_to"], "aft", "{call}");
        assert!(
            call["result_bytes"].as_u64().is_some_and(|n| n > 0),
            "{call}"
        );
        // The contract's run list carries no schema pin.
        assert!(call.get("schema_pin").is_none(), "{call}");
        assert!(
            message_at(&call["ordinal"]).to_string().contains(marker),
            "{call}"
        );
        let result_ordinal = &call["result_ordinal"];
        assert!(result_ordinal.as_u64() > call["ordinal"].as_u64(), "{call}");
        assert!(
            message_at(result_ordinal)
                .to_string()
                .contains(&format!("echo {marker}")),
            "{call}"
        );
    }
}

/// A call's outcome comes from the first that tells: the gate's record while it holds the
/// call's outcome or the call is out, else the result Claude Code stored. A record's
/// outcome sizes the result by what the record holds, its withdrawal answer for a call
/// stopped while held; a stored result by its content. A call refused by its permission
/// or by the module's own gate never ran; a missing record alone never says so. Only a
/// call the gate dispatched carries a schema pin, on reads and display rows alike.
#[tokio::test]
async fn a_calls_outcome_comes_from_its_record_then_its_stored_result() {
    let user = says("user", "outcomes please");
    let ids = [
        "done_ok",
        "done_err",
        "withdrawn",
        "held",
        "unknown",
        "permission",
        "gate",
        "error",
        "plain",
        "missing",
    ];
    let results = vec![
        ok("done_ok", "stored ok"),
        (result("done_err", "stored error", true), accepted()),
        (result("withdrawn", "stopped", true), accepted()),
        (result("held", "stopped", true), accepted()),
        (result("unknown", "stopped", true), accepted()),
        (result("permission", "Permission denied", true), denied()),
        (
            result("gate", crate::claude_code::mcp::TOOL_NOT_SELECTED, true),
            accepted(),
        ),
        (result("error", "the tool failed", true), accepted()),
        ok("plain", "plain result"),
    ];
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_calls",
            ids.iter().map(|id| call(id, json!({"id": id}))).collect(),
            results.clone(),
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_done",
            vec![json!({"type":"text","text":"done"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "outcomes-run");
    rig.catch_up().await;
    let reference = rig.reference();
    let key = |id: &str| format!("msg_calls/{id}");
    // The records are written after the results were stored, so none of them was
    // tombstoned when the results were taken in.
    for id in RECORDED {
        rig.dispatched(&key(id), &format!("pin-{id}"));
    }
    rig.settled(&key("done_ok"), SUCCEEDED);
    rig.settled(&key("done_err"), FAILED);
    for id in ["withdrawn", "held"] {
        assert!(rig
            .runner
            .tool_call_held(&reference, &key(id), "this", 1)
            .unwrap());
    }
    let withdrawal = json!({"answer": "withdrawn"});
    assert!(rig
        .runner
        .record_withdrawal(&reference, &key("withdrawn"), "this", 1, &withdrawal)
        .unwrap());
    rig.settled(&key("withdrawn"), SUCCEEDED);
    assert!(rig
        .runner
        .lose_tool_call(&reference, &key("unknown"), "this", 1)
        .unwrap());
    let listed = rig.listed(&run, 50).await;
    let stored_bytes = |id: &str| {
        let (block, _) = results
            .iter()
            .find(|(block, _)| block["tool_use_id"] == id)
            .unwrap();
        json!(block["content"].to_string().len())
    };
    let expected = [
        ("done_ok", "succeeded", json!(SUCCEEDED.len()), true),
        ("done_err", "failed", json!(FAILED.len()), true),
        (
            "withdrawn",
            "failed",
            json!(withdrawal.to_string().len()),
            true,
        ),
        ("held", "indeterminate", Value::Null, false),
        ("unknown", "indeterminate", Value::Null, false),
        (
            "permission",
            "not_executed",
            stored_bytes("permission"),
            true,
        ),
        ("gate", "not_executed", stored_bytes("gate"), true),
        ("error", "failed", stored_bytes("error"), true),
        ("plain", "succeeded", stored_bytes("plain"), true),
        ("missing", "indeterminate", Value::Null, false),
    ];
    assert_eq!(listed.len(), expected.len(), "{listed:?}");
    for (call, (id, outcome, bytes, stored)) in listed.iter().zip(&expected) {
        assert_eq!(call["tool_call_id"], *id, "{call}");
        assert_eq!(call["call_key"], key(id), "{call}");
        assert_eq!(call["outcome"], *outcome, "{call}");
        assert_eq!(call["result_bytes"], *bytes, "{call}");
        assert_eq!(call["result_ordinal"].is_u64(), *stored, "{call}");
        if RECORDED.contains(id) {
            assert_eq!(call["dispatched_to"], "aft", "{call}");
        } else if ["not_executed", "indeterminate"].contains(outcome) {
            assert!(call["dispatched_to"].is_null(), "{call}");
        }
    }
    for (id, call_key, pin) in shown(&rig).await {
        assert_eq!(call_key, key(&id));
        if RECORDED.contains(&id.as_str()) {
            assert_eq!(pin, format!("pin-{id}"), "{id}");
        } else {
            assert!(
                pin.is_null(),
                "a call never dispatched carries no pin: {id} {pin}"
            );
        }
    }
}

/// An MCP result can complete at the provider and still be an error. Claude Code's saved
/// `tool_result` carries the same failure, so run history must not read `completed` alone as
/// success.
#[tokio::test]
async fn a_completed_call_with_an_mcp_error_result_reads_failed() {
    let user = says("user", "return an error");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_mcp_error",
        vec![call("toolu_mcp_error", json!({}))],
        vec![(
            result("toolu_mcp_error", "the saved error", true),
            accepted(),
        )],
        "tool_use",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "mcp-error-run");
    rig.dispatched("msg_mcp_error/toolu_mcp_error", "pin-error");
    rig.settled(
        "msg_mcp_error/toolu_mcp_error",
        r#"{"outcome":"completed","result":{"content":[{"type":"text","text":"the provider's whole error"}],"isError":true}}"#,
    );
    rig.catch_up().await;

    let listed = rig.listed(&run, 50).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["outcome"], "failed", "{listed:?}");
}

/// The calls of [`a_calls_outcome_comes_from_its_record_then_its_stored_result`] the gate
/// recorded.
const RECORDED: [&str; 5] = ["done_ok", "done_err", "withdrawn", "held", "unknown"];

/// A call the module's gate refused because the run's last allowed step made it
/// (`stop_when.max_steps`) never ran: `run.tool_calls` lists it `not_executed`, sent to no
/// module, and neither the list, the display facts nor the display rows give it a schema
/// pin, as for every call the gate refused.
#[tokio::test]
async fn a_call_refused_at_the_step_limit_reads_not_executed_with_no_pin() {
    use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
    let user = says("user", "one step only");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_limited",
        vec![call("limited", json!({"text": "hi"}))],
        vec![(
            result("limited", NOT_EXECUTED_AT_STEP_LIMIT, true),
            accepted(),
        )],
        "tool_use",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "limited-run");
    rig.catch_up().await;
    let listed = rig.listed(&run, 50).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    let call = &listed[0];
    assert_eq!(call["call_key"], "msg_limited/limited", "{call}");
    assert_eq!(call["outcome"], "not_executed", "{call}");
    assert!(call["dispatched_to"].is_null(), "{call}");
    assert!(call.get("schema_pin").is_none(), "{call}");
    let shown = shown(&rig).await;
    assert_eq!(
        shown,
        [(
            "limited".to_owned(),
            json!("msg_limited/limited"),
            Value::Null
        )]
    );
}

/// A call no tool answered says why, on the `tool_times` of a `session.read` with display
/// facts and on the display rows alike, with the marks an OpenCode 2 call carries for the
/// same cases: the call the run's last allowed step made, which the module's gate refused
/// unrun, is `not_executed`; a call of a tool the plan doesn't name, which the gate
/// refused, is `denied`, as is a call whose permission was refused. A call that ran,
/// whether it failed or succeeded, carries no mark.
#[tokio::test]
async fn a_call_no_tool_answered_says_why_on_reads_and_display_rows() {
    use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
    let user = says("user", "why was it not answered");
    let ids = ["limited", "gate", "permission", "error", "plain"];
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_unanswered",
        ids.iter().map(|id| call(id, json!({"id": id}))).collect(),
        vec![
            (
                result("limited", NOT_EXECUTED_AT_STEP_LIMIT, true),
                accepted(),
            ),
            (
                result("gate", crate::claude_code::mcp::TOOL_NOT_SELECTED, true),
                accepted(),
            ),
            (result("permission", "Permission denied", true), denied()),
            (result("error", "the tool failed", true), accepted()),
            ok("plain", "plain result"),
        ],
        "tool_use",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    ended_turn(&rig, &user, "unanswered-run");
    rig.catch_up().await;
    let (facts, display) = rig.display().await;
    let mut times = Vec::new();
    for entry in facts["messages"].as_array().unwrap() {
        for time in entry["tool_times"].as_array().into_iter().flatten() {
            times.push((time["tool_call_id"].clone(), time["unanswered"].clone()));
        }
    }
    let mut parts = Vec::new();
    for entry in display["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part["type"] == "tool_call" {
                parts.push((part["tool_call_id"].clone(), part["unanswered"].clone()));
            }
        }
    }
    let expected: Vec<(Value, Value)> = [
        ("limited", json!("not_executed")),
        ("gate", json!("denied")),
        ("permission", json!("denied")),
        ("error", Value::Null),
        ("plain", Value::Null),
    ]
    .into_iter()
    .map(|(id, why)| (json!(id), why))
    .collect();
    assert_eq!(times, expected, "display facts: {facts}");
    assert_eq!(parts, expected, "display rows: {display}");
}

/// A call whose provider never answered because a caller stopped its run (the tool lane
/// recorded the stop as the call's outcome, `cancelled`) reads `unanswered: cancelled` on
/// the display facts' tool times and on display rows. Claude Code's stored error for it
/// can't tell the stop from a failure, so its record is kept whole when that error is
/// stored. A call of the same run whose provider answered, with an error, before the stop
/// carries no mark, and its record ends as usual.
#[tokio::test]
async fn a_call_a_callers_stop_cut_off_reads_unanswered_cancelled() {
    let user = says("user", "call both, then stop");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_stopped",
        vec![
            call("cut", json!({"id": "cut"})),
            call("answered", json!({"id": "answered"})),
        ],
        vec![
            (
                result("cut", "[Request interrupted by user for tool use]", true),
                accepted(),
            ),
            (result("answered", "the tool failed", true), accepted()),
        ],
        "tool_use",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "stopped-run");
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            let mut stopped: RunRecord = tx.run_state(&run)?.expect("the run");
            stopped.state = "cancelled".into();
            stopped.cancel_requested = true;
            tx.put_run_state(&run, &stopped)
        })
        .unwrap();
    // Both calls ran and were settled before Claude Code stored their results.
    rig.dispatched("msg_stopped/cut", "pin-cut");
    rig.settled("msg_stopped/cut", r#"{"outcome":"cancelled"}"#);
    rig.dispatched("msg_stopped/answered", "pin-answered");
    rig.settled("msg_stopped/answered", FAILED);
    rig.catch_up().await;
    let state = |key: &str| {
        rig.runner
            .tool_call_record(&rig.reference(), key)
            .unwrap()
            .map(|record| record.state)
    };
    assert_eq!(state("msg_stopped/cut"), Some(CallState::Done));
    assert_eq!(state("msg_stopped/answered"), Some(CallState::Tombstone));
    let (facts, display) = rig.display().await;
    let mut times = Vec::new();
    for entry in facts["messages"].as_array().unwrap() {
        for time in entry["tool_times"].as_array().into_iter().flatten() {
            times.push((time["tool_call_id"].clone(), time["unanswered"].clone()));
        }
    }
    let mut parts = Vec::new();
    for entry in display["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part["type"] == "tool_call" {
                parts.push((part["tool_call_id"].clone(), part["unanswered"].clone()));
            }
        }
    }
    let expected = vec![
        (json!("cut"), json!("cancelled")),
        (json!("answered"), Value::Null),
    ];
    assert_eq!(times, expected, "display facts: {facts}");
    assert_eq!(parts, expected, "display rows: {display}");
}

/// A call whose stored result agrees with its record is tombstoned and keeps its outcome,
/// now told by Claude Code's result, and its pin while the tombstone is kept; across a
/// module restart too. Once the tombstone is pruned it keeps its outcome and has no pin.
/// A call stopped while Claude Code stored an error, whose late result then succeeded,
/// keeps the record's outcome and size past both points, while history serves the error
/// Claude Code stored, which is what the model read.
#[tokio::test]
async fn tombstoned_calls_keep_their_outcomes_across_a_restart_and_pruning() {
    let user = says("user", "tombstones please");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_kept",
            vec![
                call("toolu_ok", json!({})),
                call("toolu_err", json!({})),
                call("toolu_late", json!({})),
            ],
            vec![
                ok("toolu_ok", "fine"),
                (result("toolu_err", "broken", true), accepted()),
                (result("toolu_late", "stopped", true), accepted()),
            ],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_kept_last",
            vec![json!({"type":"text","text":"kept"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let mut rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "tombstone-run");
    let reference = rig.reference();
    for id in ["toolu_ok", "toolu_err", "toolu_late"] {
        rig.dispatched(&format!("msg_kept/{id}"), &format!("pin-{id}"));
    }
    rig.settled("msg_kept/toolu_ok", SUCCEEDED);
    rig.settled("msg_kept/toolu_err", FAILED);
    rig.settled("msg_kept/toolu_late", SUCCEEDED);
    rig.catch_up().await;
    let state = |rig: &Rig, id: &str| {
        rig.runner
            .tool_call_record(&reference, &format!("msg_kept/{id}"))
            .unwrap()
            .map(|record| record.state)
    };
    assert_eq!(state(&rig, "toolu_ok"), Some(CallState::Tombstone));
    assert_eq!(state(&rig, "toolu_err"), Some(CallState::Tombstone));
    assert_eq!(state(&rig, "toolu_late"), Some(CallState::Done));
    let outcomes = |listed: &[Value]| -> Vec<(Value, Value)> {
        listed
            .iter()
            .map(|call| (call["outcome"].clone(), call["result_bytes"].clone()))
            .collect()
    };
    let expected = vec![
        (json!("succeeded"), json!("\"fine\"".len())),
        (json!("failed"), json!("\"broken\"".len())),
        (json!("succeeded"), json!(SUCCEEDED.len())),
    ];
    assert_eq!(outcomes(&rig.listed(&run, 50).await), expected);
    let pins = |shown: Vec<(String, Value, Value)>| -> Vec<Value> {
        shown.into_iter().map(|(_, _, pin)| pin).collect()
    };
    let all = vec![
        json!("pin-toolu_ok"),
        json!("pin-toolu_err"),
        json!("pin-toolu_late"),
    ];
    assert_eq!(pins(shown(&rig).await), all);
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(
        outcomes(&rig.listed(&run, 50).await),
        expected,
        "after a restart"
    );
    assert_eq!(pins(shown(&rig).await), all, "after a restart");
    // A tombstone is kept 30 days.
    let later = crate::now().0 + store::tool_call_records::TOMBSTONE_KEPT_MS + 60_000;
    assert_eq!(
        rig.runner.store.prune_tool_call_tombstones(later).unwrap(),
        2
    );
    assert_eq!(state(&rig, "toolu_ok"), None);
    assert_eq!(state(&rig, "toolu_late"), Some(CallState::Done));
    assert_eq!(
        outcomes(&rig.listed(&run, 50).await),
        expected,
        "after pruning"
    );
    assert_eq!(
        pins(shown(&rig).await),
        vec![Value::Null, Value::Null, json!("pin-toolu_late")],
        "after pruning"
    );
    // History serves the result Claude Code stored for the stopped call, unchanged.
    let history = rig.call("session.history", json!({"limit": 50})).await;
    assert!(
        history.to_string().contains(
            &json!({"type":"tool_result","tool_use_id":"toolu_late","content":"stopped","is_error":true})
                .to_string()
        ),
        "{history}"
    );
}

/// Kit cases `run_tool_calls_indeterminate_until_result` and
/// `run_tool_calls_result_ordinal_tracks_storage`: a call the gate sent from the reply
/// Claude Code is still writing (stored only once the next request carries it) is listed
/// while it is out, `indeterminate`, with no result, first in its message, at the ordinal
/// that message will take, with the arguments the reply gave it. Once its result is stored
/// it reads `succeeded` with its result's size, at the same place, and its result ordinal
/// names the message holding the result.
#[tokio::test]
async fn a_call_still_out_is_listed_until_its_result_is_stored() {
    let user = says("user", "hold the call");
    let mut script = Script::default();
    script.prompt(&user);
    // The reply's rows are in the file; no request carries them yet.
    let held = call("toolu_held", json!({"marker": "HELD"}));
    let at = script.tick();
    script.lines.push(
        json!({"type":"assistant","timestamp":at,"message":{"id":"msg_out","role":"assistant",
            "model":"claude-haiku-5-5","content":[held.clone()],"stop_reason":"tool_use",
            "usage":{"input_tokens":10,"output_tokens":2}}})
        .to_string(),
    );
    let rig = Rig::new(&script.text()).await;
    own_fact_turn(&rig, &user);
    rig.catch_up().await;
    let key = "msg_out/toolu_held";
    rig.dispatched(key, "pin-held");
    assert!(rig
        .runner
        .tool_call_held(&rig.reference(), key, "this", 1)
        .unwrap());
    let during = rig.listed("facts-run", 10).await;
    assert_eq!(during.len(), 1, "{during:?}");
    let open = &during[0];
    assert_eq!(open["outcome"], "indeterminate", "{open}");
    assert!(open["result_bytes"].is_null(), "{open}");
    assert!(open["result_ordinal"].is_null(), "{open}");
    assert_eq!(open["position"], 0, "{open}");
    assert_eq!(open["call_key"], key, "{open}");
    assert_eq!(open["args"], json!({"marker": "HELD"}), "{open}");
    assert_eq!(open["name"], "echo", "{open}");
    // The call answers, and Claude Code's next request carries the reply and its result.
    rig.settled(key, SUCCEEDED);
    let answer = json!({"role":"assistant","content":[held]});
    let stored = json!({"role":"user","content":[result("toolu_held", "HELD_RESULT", false)]});
    rig.append(&[
        json!({"type":"user","timestamp":"2026-01-01T00:00:30.000Z","message":stored,
            "permissionDecision":accepted()})
        .to_string(),
        request(
            "request-held",
            script.request.as_deref(),
            1,
            &[&answer, &stored],
        ),
    ]);
    rig.catch_up().await;
    let after = rig.listed("facts-run", 10).await;
    assert_eq!(after.len(), 1, "{after:?}");
    let done = &after[0];
    assert_eq!(done["outcome"], "succeeded", "{done}");
    assert!(
        done["result_bytes"].as_u64().is_some_and(|n| n > 0),
        "{done}"
    );
    for member in [
        "tool_call_id",
        "call_key",
        "name",
        "args",
        "ordinal",
        "position",
    ] {
        assert_eq!(done[member], open[member], "{member} moved: {done}");
    }
    let read = rig
        .call("session.read", json!({"from_ordinal": 1, "limit": 50}))
        .await;
    let message_at = |ordinal: &Value| {
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["ordinal"] == *ordinal)
            .map(|entry| entry["message"].to_string())
            .unwrap_or_else(|| panic!("no message at {ordinal}: {read}"))
    };
    assert!(message_at(&done["ordinal"]).contains("HELD"), "{done}");
    assert!(
        done["result_ordinal"].as_u64() >= done["ordinal"].as_u64(),
        "{done}"
    );
    assert!(
        message_at(&done["result_ordinal"]).contains("HELD_RESULT"),
        "{done}"
    );
}

/// Kit case `call_identity_imported_call_carrier`: a call a moved session imported keeps
/// the key its previous runner gave it, and names that runner as its `call_carrier`, on the
/// display row, the display facts' tool times and the read's call attribution, as on
/// OpenCode 2 and Pi. The session's own call, in the same reply, carries this module's key
/// and no carrier.
#[tokio::test]
async fn an_imported_call_names_its_carrier_and_keeps_its_key() {
    use crate::runner::call_identity::ImportedCalls;
    let user = says("user", "imported calls");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_moved",
            vec![
                call("toolu_moved", json!({"id": "moved"})),
                call("toolu_own", json!({"id": "own"})),
            ],
            vec![ok("toolu_moved", "moved"), ok("toolu_own", "own")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_moved_done",
            vec![json!({"type":"text","text":"done"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    ended_turn(&rig, &user, "moved-run");
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.imported_calls.push(ImportedCalls {
        carrier: "source-runner".into(),
        through: None,
        keys: [("msg_moved/toolu_moved".to_owned(), "source-key".to_owned())].into(),
    });
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, crate::now().0))
        .unwrap();
    rig.catch_up().await;
    let expected = vec![
        (
            json!("toolu_moved"),
            json!("source-key"),
            json!("source-runner"),
        ),
        (
            json!("toolu_own"),
            json!("msg_moved/toolu_own"),
            Value::Null,
        ),
    ];
    let (facts, display) = rig.display().await;
    let mut times = Vec::new();
    let mut attributed = Vec::new();
    for entry in facts["messages"].as_array().unwrap() {
        for time in entry["tool_times"].as_array().into_iter().flatten() {
            times.push((
                time["tool_call_id"].clone(),
                time["call_key"].clone(),
                time["call_carrier"].clone(),
            ));
        }
        for call in entry["tool_calls"].as_array().into_iter().flatten() {
            attributed.push((
                call["tool_call_id"].clone(),
                call["call_key"].clone(),
                call["call_carrier"].clone(),
            ));
        }
    }
    let mut parts = Vec::new();
    for entry in display["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part["type"] == "tool_call" {
                parts.push((
                    part["tool_call_id"].clone(),
                    part["call_key"].clone(),
                    part["call_carrier"].clone(),
                ));
            }
        }
    }
    assert_eq!(parts, expected, "display rows: {display}");
    assert_eq!(times, expected, "display facts: {facts}");
    assert_eq!(attributed, expected, "read attribution: {facts}");
}

/// Kit case `run_tool_calls_result_ordinal_tracks_storage`, with the answer making the call
/// stored while the call runs, as Claude Code's answers are: the call's record ends as
/// soon as its tool answers, before Claude Code's next request stores its result. Until
/// then the call reads `indeterminate`, with no result size and no result ordinal, at its
/// answer's stored ordinal; once the result is stored it reads `succeeded`, naming the
/// message holding the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_whose_result_isnt_stored_yet_reads_open() {
    use crate::claude_code::gateway::GatewaySessions;
    let rig = super::live::played("cc-calls-unstored").await;
    let reference = rig.reference();
    let prompt = says("user", "store it early");
    let uuid = rig.send("store it early", "early-1").await;
    rig.took(&uuid, &prompt, "early-1");
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_early", "toolu_early");
    gateway.response_complete(&reference, "msg_early", 1);
    let key = "msg_early/toolu_early";
    rig.dispatched(key, "pin-early");
    rig.runner.plan_call_dispatched(&reference, key);
    let early = call("toolu_early", json!({"marker": "EARLY"}));
    let mut row: Value = serde_json::from_str(&facts_row(
        "msg_early",
        json!([early.clone()]),
        1,
        "tool_use",
        10,
        2,
    ))
    .unwrap();
    row["requestRef"] = json!("early-1");
    rig.append(&[row.to_string()]);
    for _ in 0..200 {
        rig.catch_up().await;
        if rig.runner.holds_message(&reference, "msg_early").unwrap() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(rig.runner.holds_message(&reference, "msg_early").unwrap());
    let run = rig
        .call("session.send_status", json!({"send_id": "early-1"}))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // The tool answered; Claude Code hasn't sent the request storing the result yet.
    rig.settled(key, SUCCEEDED);
    let during = rig.listed(&run, 10).await;
    assert_eq!(during.len(), 1, "{during:?}");
    let open = &during[0];
    assert_eq!(open["outcome"], "indeterminate", "{open}");
    assert!(open["result_bytes"].is_null(), "{open}");
    assert!(open["result_ordinal"].is_null(), "{open}");
    assert!(open["ordinal"].is_u64(), "{open}");
    assert_eq!(open["call_key"], key, "{open}");
    let answer = json!({"role": "assistant", "content": [early]});
    let stored = json!({"role": "user", "content": [result("toolu_early", "EARLY_RESULT", false)]});
    rig.append(&[
        json!({"type": "user", "timestamp": "2026-01-01T00:00:03.000Z", "message": stored,
            "permissionDecision": accepted()})
        .to_string(),
        request("early-2", Some("early-1"), 1, &[&answer, &stored]),
    ]);
    rig.catch_up().await;
    let after = rig.listed(&run, 10).await;
    let done = &after[0];
    assert_eq!(done["outcome"], "succeeded", "{done}");
    assert_eq!(done["ordinal"], open["ordinal"], "{done}");
    let ordinal = done["result_ordinal"]
        .as_u64()
        .unwrap_or_else(|| panic!("a finished call names no result ordinal: {done}"));
    let read = rig
        .call("session.read", json!({"from_ordinal": ordinal, "limit": 1}))
        .await;
    assert!(
        read["messages"][0]["message"]
            .to_string()
            .contains("EARLY_RESULT"),
        "{done}: {read}"
    );
}

/// Kit case `run_tool_calls_positions_identify_siblings`: two calls of one reply, with
/// thinking before the first and text between them, are told apart by their position
/// among the reply's calls, at the reply's one ordinal.
#[tokio::test]
async fn sibling_calls_are_told_apart_by_their_position() {
    let user = says("user", "two calls");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_siblings",
            vec![
                json!({"type":"thinking","thinking":"two of them","signature":"sig"}),
                call("toolu_one", json!({"marker": "ONE"})),
                json!({"type":"text","text":"and then"}),
                call("toolu_two", json!({"marker": "TWO"})),
            ],
            vec![ok("toolu_one", "one"), ok("toolu_two", "two")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_siblings_last",
            vec![json!({"type":"text","text":"both"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "siblings-run");
    rig.catch_up().await;
    let listed = rig.listed(&run, 50).await;
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(listed[0]["args"], json!({"marker": "ONE"}));
    assert_eq!(listed[0]["position"], 0);
    assert_eq!(listed[1]["args"], json!({"marker": "TWO"}));
    assert_eq!(listed[1]["position"], 1);
    assert_eq!(listed[0]["ordinal"], listed[1]["ordinal"]);
}

/// Kit case `run_tool_calls_unknown_run_refused`: a run the session never had is refused
/// `unknown_run`, a run that called nothing lists no call, and a misspelled cursor or a
/// limit of zero is refused naming the field.
#[tokio::test]
async fn an_unknown_run_or_a_malformed_request_is_refused() {
    let user = says("user", "no calls");
    let mut script = Script::default();
    script.prompt(&user).reply(
        "msg_plain",
        vec![json!({"type":"text","text":"nothing to call"})],
        vec![],
        "end_turn",
        SPENT,
    );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "plain-run");
    rig.catch_up().await;
    let refused = rig
        .refused("run.tool_calls", json!({"run_id": "run-never-made"}))
        .await;
    assert_eq!(refused.code, errors::UNKNOWN_RUN, "{refused:?}");
    assert!(rig.listed(&run, 50).await.is_empty());
    for (params, field) in [
        (json!({"run_id": run, "from": "x"}), "from"),
        (json!({"run_id": run, "limit": 0}), "limit"),
    ] {
        let refused = rig.refused("run.tool_calls", params).await;
        assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
        assert_eq!(
            refused
                .detail
                .as_ref()
                .map(|detail| detail["field"].clone()),
            Some(json!(field)),
            "{refused:?}"
        );
    }
}

/// A `tool_use` id two responses made, the earlier one's call completed: the later one
/// was refused by the gate as ambiguous and never ran. Each key keeps what its own record
/// or stored result tells: the earlier `succeeded`, with its pin, the later `not_executed`
/// with none.
#[tokio::test]
async fn a_tool_use_id_two_responses_made_keeps_each_keys_own_outcome() {
    let user = says("user", "twice please");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_earlier",
            vec![call("toolu_twice", json!({"n": 1}))],
            vec![ok("toolu_twice", "ran once")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_later",
            vec![call("toolu_twice", json!({"n": 2}))],
            vec![(
                result("toolu_twice", crate::claude_code::mcp::AMBIGUOUS, true),
                accepted(),
            )],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_twice_last",
            vec![json!({"type":"text","text":"done"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "twice-run");
    rig.dispatched("msg_earlier/toolu_twice", "pin-earlier");
    rig.settled("msg_earlier/toolu_twice", SUCCEEDED);
    rig.catch_up().await;
    let listed = rig.listed(&run, 50).await;
    let summary: Vec<(Value, Value)> = listed
        .iter()
        .map(|call| (call["call_key"].clone(), call["outcome"].clone()))
        .collect();
    assert_eq!(
        summary,
        [
            (json!("msg_earlier/toolu_twice"), json!("succeeded")),
            (json!("msg_later/toolu_twice"), json!("not_executed")),
        ]
    );
    let shown = shown(&rig).await;
    assert_eq!(
        shown,
        [
            (
                "toolu_twice".to_owned(),
                json!("msg_earlier/toolu_twice"),
                json!("pin-earlier")
            ),
            (
                "toolu_twice".to_owned(),
                json!("msg_later/toolu_twice"),
                Value::Null
            ),
        ]
    );
}

/// Kit cases `call_identity_key_matches_attribution`, `call_identity_pin_frozen_at_dispatch`
/// and `call_identity_denied_call_has_no_pin`, on the surfaces a Claude Code session
/// serves (display history, and the display facts of `session.read`): every call carries
/// the key `run.tool_calls` lists it under; a call the gate dispatched carries the pin it
/// was dispatched under, as recorded then, never one computed later; a call refused before
/// any dispatch carries its key and no pin.
#[tokio::test]
async fn each_call_shows_its_runs_key_and_only_a_dispatched_call_its_pin() {
    let user = says("user", "keys and pins");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_keys",
            vec![
                call("toolu_left", json!({"side": "left"})),
                call("toolu_right", json!({"side": "right"})),
                call("toolu_refused", json!({"side": "none"})),
            ],
            vec![
                ok("toolu_left", "left"),
                ok("toolu_right", "right"),
                (result("toolu_refused", "Permission denied", true), denied()),
            ],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_keys_last",
            vec![json!({"type":"text","text":"keyed"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "keys-run");
    let pin = "tp1:echo:sha256-dispatched:mutating";
    for id in ["toolu_left", "toolu_right"] {
        rig.dispatched(&format!("msg_keys/{id}"), pin);
        rig.settled(&format!("msg_keys/{id}"), SUCCEEDED);
    }
    rig.catch_up().await;
    let listed = rig.listed(&run, 50).await;
    let key_of = |id: &str| {
        listed
            .iter()
            .find(|call| call["tool_call_id"] == id)
            .unwrap_or_else(|| panic!("{id} not listed: {listed:?}"))["call_key"]
            .clone()
    };
    let shown = shown(&rig).await;
    assert_eq!(shown.len(), 3, "{shown:?}");
    for (id, call_key, shown_pin) in shown {
        assert_eq!(call_key, key_of(&id), "{id}");
        match id.as_str() {
            "toolu_refused" => assert!(shown_pin.is_null(), "{shown_pin}"),
            _ => assert_eq!(shown_pin, pin, "{id}"),
        }
    }
}

/// A call that a check of the plan refused is told on `session.subscribe` without a schema
/// pin, as reads and display rows show it: its record names only the definition it was
/// offered under. A call of the same reply that was sent is told with its pin on all of
/// them. A later subscription's replay says the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_a_check_refused_is_told_live_without_a_pin() {
    let rig = live::played("cc-live-refused-call").await;
    let start = json!({"from": "start"});
    let mut subscription = rig.runner.subscribe(&rig.binding, &start).await.unwrap();
    let prompt = says("user", "check both calls");
    let uuid = rig.send("check both calls", "checked-1").await;
    rig.took(&uuid, &prompt, "checked-1");
    rig.denied_by_a_check("msg_checked/refused", "pin-offered");
    rig.settled(
        "msg_checked/refused",
        r#"{"outcome":"provider_error","code":"pre_tool_denied","message":"Ask first."}"#,
    );
    rig.dispatched("msg_checked/sent", "pin-sent");
    rig.settled("msg_checked/sent", SUCCEEDED);
    let calls = [call("refused", json!({})), call("sent", json!({}))];
    let answer = json!({"role": "assistant", "content": calls});
    let results = json!({"role": "user", "content": [
        result("refused", "Ask first.", true), result("sent", "echoed", false)]});
    rig.append(&[
        facts_row("msg_checked", json!([calls[0]]), 1, "tool_use", 10, 2),
        facts_row("msg_checked", json!([calls[1]]), 2, "tool_use", 10, 2),
        json!({"type":"user","timestamp":"2026-01-01T00:00:03.000Z","message":results}).to_string(),
        request("checked-2", Some("checked-1"), 1, &[&answer, &results]),
    ]);
    rig.catch_up().await;
    let both_ended = |seen: &[Value]| {
        let ends = seen.iter().filter(|event| event["type"] == "tool_finished");
        ends.count() == 2
    };
    let mut replay = rig.runner.subscribe(&rig.binding, &start).await.unwrap();
    for subscription in [&mut subscription, &mut replay] {
        let mut seen = Vec::new();
        live::until(&rig, subscription, &mut seen, "both ends", both_ended).await;
        let end = |id: &str| &seen[live::at(&seen, "tool_finished", None, Some(id))];
        let refused = end("refused");
        assert_eq!(refused["outcome"], "denied", "{refused}");
        assert_eq!(refused["reason"], "pre_tool_denied", "{refused}");
        assert!(refused.get("schema_pin").is_none(), "{refused}");
        assert_eq!(end("sent")["schema_pin"], "pin-sent", "{seen:#?}");
    }
    let expected = [("refused", Value::Null), ("sent", json!("pin-sent"))]
        .map(|(id, pin)| (id.to_owned(), json!(format!("msg_checked/{id}")), pin));
    assert_eq!(shown(&rig).await, expected);
}

/// Each `tool_result` row Claude Code stores shows its call's cut counts on its display
/// row, bound before the row is handed to the runner. The call is the answer whose
/// result row is among the entry's own rows: a `tool_use` id a later answer reused takes
/// only the later answer's counts, in the later entry. A result Claude Code wrote itself
/// in place of the call's answer (an error for a call recorded as completed) shows none,
/// as does an uncut call. Display limits only set `truncated`, and the counts survive a
/// restart.
#[tokio::test]
async fn a_stored_result_shows_its_calls_cut_counts_bound_from_its_own_row() {
    use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
    let user = says("user", "cut please");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_one",
            vec![
                call("toolu_cut", json!({})),
                call("toolu_stub", json!({})),
                call("toolu_x", json!({})),
            ],
            vec![
                ok("toolu_cut", "kept"),
                (result("toolu_stub", "stopped", true), accepted()),
                ok("toolu_x", "first"),
            ],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_two",
            vec![call("toolu_x", json!({}))],
            vec![ok("toolu_x", "second")],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_end",
            vec![json!({"type":"text","text":"done"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let mut rig = Rig::new(&script.text()).await;
    ended_turn(&rig, &user, "cut-run");
    let succeeded: Value = serde_json::from_str(SUCCEEDED).unwrap();
    for (key, cut) in [
        ("msg_one/toolu_cut", Some(ResultCut::new(0, 1))),
        ("msg_one/toolu_stub", Some(ResultCut::new(4, 4))),
        ("msg_one/toolu_x", None),
        ("msg_two/toolu_x", Some(ResultCut::new(2, 3))),
    ] {
        rig.dispatched(key, "pin");
        match cut {
            Some(cut) => assert!(rig
                .runner
                .settle_cut_tool_call_for_test(&rig.reference(), key, "this", 1, &succeeded, cut)
                .unwrap()),
            None => rig.settled(key, SUCCEEDED),
        }
    }
    rig.catch_up().await;
    let shown = |display: &Value| -> Vec<(Value, Value, Value)> {
        display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|entry| {
                entry["row"]["parts"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .filter(|part| part["type"] == "tool_result")
            .map(|part| {
                (
                    part["tool_call_id"].clone(),
                    part["cut"].clone(),
                    json!(part["truncated"] == true),
                )
            })
            .collect()
    };
    let expected = |limited: bool| {
        vec![
            (
                json!("toolu_cut"),
                json!({"lines_omitted": 0, "bytes_omitted": 1}),
                json!(limited),
            ),
            (json!("toolu_stub"), Value::Null, json!(limited)),
            (json!("toolu_x"), Value::Null, json!(limited)),
            (
                json!("toolu_x"),
                json!({"lines_omitted": 2, "bytes_omitted": 3}),
                json!(limited),
            ),
        ]
    };
    let limits = json!({"arguments_bytes": 1, "result_bytes": 1, "error_result_bytes": 1});
    for _ in 0..2 {
        let whole = rig
            .call("session.history", json!({"form": "display", "limit": 50}))
            .await;
        assert_eq!(shown(&whole), expected(false), "{whole}");
        let limited = rig
            .call(
                "session.history",
                json!({"form": "display", "limit": 50, "limits": limits}),
            )
            .await;
        assert_eq!(shown(&limited), expected(true), "{limited}");
        rig.restart().await;
        rig.catch_up().await;
    }
}

/// A provider's completed answer that is itself an error, as Claude Code stores it: a
/// failed `tool_result`.
const FAILED_RESULT: &str = r#"{"outcome":"completed","result":{"content":[{"type":"text","text":"the provider's error"}],"isError":true,"errorCode":"echo_failed"}}"#;

/// One call whose provider answered with an error result, stored by Claude Code as a
/// failed `tool_result`; the call's record is written after that result was stored.
async fn failed_result_rig() -> (Rig, String) {
    let user = says("user", "fail please");
    let mut script = Script::default();
    script
        .prompt(&user)
        .reply(
            "msg_fail",
            vec![call("toolu_fail", json!({}))],
            vec![(
                result("toolu_fail", "the provider's error", true),
                accepted(),
            )],
            "tool_use",
            SPENT,
        )
        .reply(
            "msg_fail_last",
            vec![json!({"type":"text","text":"failed"})],
            vec![],
            "end_turn",
            SPENT,
        );
    let rig = Rig::new(&script.text()).await;
    let run = ended_turn(&rig, &user, "failed-result-run");
    rig.dispatched("msg_fail/toolu_fail", "pin-fail");
    (rig, run)
}

/// The runner's cut counts of a call whose provider answered with an error result show
/// on the failed result Claude Code stored: the record and the stored result agree that
/// the call failed.
#[tokio::test]
async fn a_failed_provider_result_shows_its_calls_cut_counts() {
    use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
    let (rig, _) = failed_result_rig().await;
    let failed: Value = serde_json::from_str(FAILED_RESULT).unwrap();
    assert!(rig
        .runner
        .settle_cut_tool_call_for_test(
            &rig.reference(),
            "msg_fail/toolu_fail",
            "this",
            1,
            &failed,
            ResultCut::new(1, 2),
        )
        .unwrap());
    rig.catch_up().await;
    let display = rig
        .call("session.history", json!({"form": "display", "limit": 50}))
        .await;
    let cuts: Vec<Value> = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|part| part["type"] == "tool_result")
        .map(|part| part["cut"].clone())
        .collect();
    assert_eq!(
        cuts,
        [json!({"lines_omitted": 1, "bytes_omitted": 2})],
        "{display}"
    );
}

/// The record of a call whose provider answered with an error result is tombstoned once
/// Claude Code has stored that result, as a successful call's is, and keeps reading
/// failed across a module restart.
#[tokio::test]
async fn a_failed_provider_results_record_tombstones_and_reads_failed_across_a_restart() {
    let (mut rig, run) = failed_result_rig().await;
    rig.settled("msg_fail/toolu_fail", FAILED_RESULT);
    rig.catch_up().await;
    let reference = rig.reference();
    let state = |rig: &Rig| {
        rig.runner
            .tool_call_record(&reference, "msg_fail/toolu_fail")
            .unwrap()
            .map(|record| record.state)
    };
    assert_eq!(state(&rig), Some(CallState::Tombstone));
    let outcomes = |listed: &[Value]| -> Vec<Value> {
        listed.iter().map(|call| call["outcome"].clone()).collect()
    };
    assert_eq!(outcomes(&rig.listed(&run, 50).await), [json!("failed")]);
    rig.restart().await;
    rig.catch_up().await;
    assert_eq!(state(&rig), Some(CallState::Tombstone), "after a restart");
    assert_eq!(
        outcomes(&rig.listed(&run, 50).await),
        [json!("failed")],
        "after a restart"
    );
}
