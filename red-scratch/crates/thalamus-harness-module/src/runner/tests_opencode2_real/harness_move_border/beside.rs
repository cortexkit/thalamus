//! Turns with everything that can stand beside a message, and what the apps and the compaction
//! provider read beside those messages on each harness.
use super::*;

/// The names of the module that sends notices and of the one that adds text to a tool result.
const REPORTS: &str = "report-module";
const RIDES: &str = "magic-context";

/// `plan` for a chat whose replies have rich UI and say how the model was told to answer, with
/// a provider of tools and two modules that may send into it.
pub(super) fn with_records(rig: &Rig, mut plan: Value) -> Value {
    let stamp = json!({"dialect":"1.0","catalog_digest":"c".repeat(64)});
    let mut stamps = rig.provider.rich_ui.lock().unwrap();
    stamps.insert("prefrontal-core".into(), stamp);
    plan["reply_method"] = json!("say");
    plan["senders"] = json!([{"module":RIDES},{"module":REPORTS,"idle_start":true}]);
    plan
}

fn of_module(binding: &Binding, module: &str) -> Binding {
    let mut binding = binding.clone();
    binding.principal = Some(subc_protocol::Principal::Reserved {
        module_id: module.into(),
    });
    binding
}

async fn run_of(rig: &Rig, binding: &Binding, send: Value) -> Value {
    let sent = rig.call(binding, "session.send", send).await;
    assert!(sent["run_id"].is_string(), "{sent}");
    sent["run_id"].clone()
}

async fn completed(rig: &Rig, binding: &Binding, run: &Value) {
    let status = settle(&rig.runner, binding, run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
}

/// Three turns: a prompt with a photo that an app sent, whose call finished with a module's
/// note on its result; one whose call failed; and a module's notice.
pub(super) async fn turns(rig: &Rig, source: &Binding) {
    let answer = |tool: &str, reply: Value| {
        let mut replies = rig.provider.tool_replies.lock().unwrap();
        replies.insert(("aft".into(), tool.into()), reply);
    };
    answer(
        "bash",
        json!({"content":[{"type":"text","text":"SOURCE-RESULT"}]}),
    );
    answer(
        "edit",
        json!({"content":[{"type":"text","text":"SOURCE-FAILURE"}],"isError":true,
            "errorCode":"edit_failed"}),
    );
    let png = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, PNG).unwrap();
    let photo = upload(rig, source, &png).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = run_of(
        rig,
        source,
        json!({"prompt":"SOURCE-RECORDED-1 EACH_TOOL","send_id":"recorded-1",
            "client_message_id":"typed-1","content":[{"type":"upload","upload_id":photo}]}),
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let called = || {
            let requests = rig.provider.requests.lock().unwrap();
            let mut requests = requests.iter();
            requests.any(|(module, body)| module == "aft" && body["name"] == "bash")
        };
        while !called() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the tool call never started");
    let note = json!({"prompt":"SOURCE-NOTE","send_id":"note-1","delivery":["tool_result"]});
    let accepted = rig
        .call(&of_module(source, RIDES), "session.send", note)
        .await;
    assert!(accepted.get("code").is_none(), "{accepted}");
    *rig.provider.tool_gate.lock().unwrap() = None;
    gate.add_permits(1);
    completed(rig, source, &run).await;

    let failing = json!({"prompt":"SOURCE-RECORDED-2 EDIT_TURN","send_id":"recorded-2"});
    let run = run_of(rig, source, failing).await;
    completed(rig, source, &run).await;

    let reports = of_module(source, REPORTS);
    let notice = json!({"prompt":"SOURCE-RECORDED-3","send_id":"notice-1","notice":true});
    let run = run_of(rig, &reports, notice).await;
    completed(rig, source, &run).await;
}

/// Every message after a number as an app reads it, and as its display row.
pub(super) struct Reading {
    pub rows: Vec<Value>,
    pub shown: Vec<Value>,
}

async fn pages(
    runner: &Arc<Runner>,
    binding: &Binding,
    method: &str,
    after: u64,
    params: &Value,
) -> Vec<Value> {
    let (mut rows, mut from) = (Vec::new(), Some(after + 1));
    while let Some(at) = from {
        let mut params = params.clone();
        params["from_ordinal"] = json!(at);
        let page = ask(runner, binding, method, params).await.unwrap();
        rows.extend(page["messages"].as_array().unwrap().iter().cloned());
        from = page["next_from_ordinal"].as_u64();
    }
    rows
}

pub(super) async fn reading(runner: &Arc<Runner>, binding: &Binding, after: u64) -> Reading {
    let read = json!({"limit":100,"include_sealed":true,"include_display_facts":true,
        "include_rich_ui":true,"include_reply_method":true,"media":"media_refs",
        "tool_media":"refs"});
    let display = json!({"limit":100,"include_sealed":true,"form":"display"});
    let own = Reading {
        rows: pages(runner, binding, "session.read", after, &read).await,
        shown: pages(runner, binding, "session.history", after, &display).await,
    };
    // One message has one time, whoever reads it.
    let times: BTreeMap<String, Value> = own
        .rows
        .iter()
        .map(|row| (text_of(&row["mid"]), row["written_at"].clone()))
        .collect();
    for entry in entries(runner, binding, after).await {
        let mid = text_of(&entry["mid"]);
        assert_eq!(Some(&entry["written_at"]), times.get(&mid), "{entry}");
    }
    own
}

fn text_of(value: &Value) -> String {
    value.as_str().unwrap_or_default().to_owned()
}

/// Everything that reads the same on every harness. Which part a fact names and on which piece
/// of a reply a run ends follow from how the harness divides a message, so they are left out.
/// A call is known by its key, which no switch changes.
fn facts(row: &Value) -> Value {
    let names = [
        "created_at",
        "completed_at",
        "delivered_as",
        "sender",
        "send_id",
        "client_message_id",
        "speaks_for",
        "notice",
        "keep",
        "rich_ui",
        "reply_method",
    ];
    let mut own: serde_json::Map<String, Value> = names
        .into_iter()
        .filter(|name| !row[*name].is_null())
        .map(|name| (name.to_owned(), row[name].clone()))
        .collect();
    own.insert("run".into(), row["run"]["run_id"].clone());
    let list = |name: &str| row[name].as_array().cloned().unwrap_or_default();
    let keys: Vec<Value> = list("tool_calls")
        .iter()
        .map(|call| call["call_key"].clone())
        .collect();
    own.insert("calls".into(), json!(keys));
    let times: Vec<Value> = list("tool_times")
        .iter()
        .map(|call| json!([call["call_key"], call["started_at"], call["finished_at"]]))
        .collect();
    own.insert("times".into(), json!(times));
    Value::Object(own)
}

/// The marks of a display row and the keys of its calls.
fn display(row: &Value) -> Value {
    let row = if row["row"].is_object() {
        &row["row"]
    } else {
        row
    };
    let parts = row["parts"].as_array().cloned().unwrap_or_default();
    let calls: Vec<Value> = parts
        .iter()
        .filter(|part| part["call_key"].is_string())
        .map(|part| part["call_key"].clone())
        .collect();
    json!([
        row["sender"],
        row["client_message_id"],
        row["notice"],
        row["keep"],
        row["rich_ui"],
        calls
    ])
}

/// The notices that went out with a call, without the part that names the call. A row that came
/// from another harness always names the runner that gave the call its key, and a session's own
/// row leaves out its own runner.
fn notices(rows: &[Value]) -> Vec<Value> {
    let mut notices: Vec<Value> = rows
        .iter()
        .filter_map(|row| row["notices"].as_array())
        .flatten()
        .cloned()
        .collect();
    for notice in &mut notices {
        let notice = notice.as_object_mut().unwrap();
        notice.remove("part");
        let carrier = notice
            .entry("call_carrier")
            .or_insert(json!("thalamus-harness"));
        assert_eq!(*carrier, "thalamus-harness");
    }
    notices
}

/// Each run that `rows` name, with the numbers of the rows that say it ended.
fn ends(rows: &[Value]) -> BTreeMap<String, Vec<usize>> {
    let mut ends: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        if let Some(run) = row["run"]["run_id"].as_str() {
            let own = ends.entry(run.to_owned()).or_default();
            if row["run"]["final"] == true {
                own.push(at);
            }
        }
    }
    ends
}

/// The chat really has what these comparisons are about.
pub(super) fn assert_recorded(reading: &Reading) {
    let some = |test: &dyn Fn(&Value) -> bool| reading.rows.iter().any(test);
    assert!(some(&|row| row["client_message_id"] == "typed-1"));
    assert!(some(
        &|row| row["notice"] == true && row["sender"] == REPORTS
    ));
    assert!(some(
        &|row| row["rich_ui"].is_object() && row["reply_method"] == "say"
    ));
    let calls = reading
        .rows
        .iter()
        .filter_map(|row| row["tool_calls"].as_array());
    assert!(calls.flatten().count() >= 2, "a finished and a failed call");
    assert_eq!(notices(&reading.rows).len(), 1);
    let times: Vec<_> = reading
        .rows
        .iter()
        .map(|row| row["written_at"].as_u64())
        .collect();
    let mut apart = times.clone();
    apart.dedup();
    assert_eq!(
        times, apart,
        "two messages have one time: they can't be told apart"
    );
}

/// Every message of `before` says the same in `now`, which can hold it as several rows and can
/// have newer messages after it.
pub(super) fn assert_same(case: &str, before: &Reading, now: &Reading) {
    for (row, old) in before.rows.iter().zip(&before.shown) {
        let at = now
            .rows
            .iter()
            .position(|other| {
                other["written_at"] == row["written_at"] && other["role"] == row["role"]
            })
            .unwrap_or_else(|| panic!("{case}: {row} has no counterpart"));
        assert_eq!(facts(&now.rows[at]), facts(row), "{case}");
        assert_eq!(display(&now.shown[at]), display(old), "{case}");
    }
    let time = |row: &Value| row["written_at"].as_u64();
    let (first, last) = (time(&before.rows[0]), time(before.rows.last().unwrap()));
    let same: Vec<Value> = now
        .rows
        .iter()
        .filter(|row| (first..=last).contains(&time(row)))
        .cloned()
        .collect();
    assert_eq!(notices(&same), notices(&before.rows), "{case}");
    let (own, other) = (ends(&before.rows), ends(&same));
    assert_eq!(
        own.keys().collect::<Vec<_>>(),
        other.keys().collect::<Vec<_>>(),
        "{case}"
    );
    for (run, at) in &other {
        assert_eq!(at.len(), own[run].len(), "{case}: run {run} ends once");
        let newest = same
            .iter()
            .rposition(|row| row["run"]["run_id"] == run.as_str());
        assert!(at.iter().all(|at| Some(*at) == newest), "{case}: run {run}");
    }
}
