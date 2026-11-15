//! First contact with a moved head whose marker was written by the move script, not by
//! the module. Only this rig's server store is edited; the server stays running.
use super::*;
use base64::Engine;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use thalamus_harness_opencode::http::recorded;
use tracing_subscriber::prelude::*;

const CHECKPOINT: u64 = 10_000;
const HEAD: &str = "MOVED_VIEW_HEAD synthetic history summary.";
const NEWEST: &str = "MOVED_NEWEST the one retained historical message.";
const SUMMARY: &str = "SCRIPT_MARKER_SUMMARY must never reach the model.";
const FIRST: &str = "FIRST_MOVED_PROMPT EACH_TOOL then answer.";
const SECOND: &str = "SECOND_MOVED_PROMPT answer normally.";

/// A global layer sees the plugin's asynchronously delivered reports on runtime worker
/// threads too. Counting successful comparisons prevents a silent logger from passing.
#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Reports {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
        }
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            matches!(message.as_str(), "step numbers" | "step numbers differ")
                || message.contains("refused")
        }) {
            self.0.lock().unwrap().push(fields.0);
        }
    }
}

fn managed() -> Value {
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// Make every historical text recognisable, including reasoning and tool results, so
/// an old part leaking into a model request cannot hide behind a repeated canned reply.
fn mark_texts(value: &mut Value, marker: &str) {
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                if key == "text" && value.is_string() {
                    *value = json!(format!("{marker} {}", value.as_str().unwrap()));
                } else {
                    mark_texts(value, marker);
                }
            }
        }
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| mark_texts(value, marker)),
        _ => {}
    }
}

/// Copy real server-decoded shapes, as the moved-head tests do, without registering the
/// imported session with the runner. Importing a few dozen rows needs no server restart.
async fn history(rig: &Rig, id: &str, size: usize) -> Vec<Value> {
    let seed = rig.binding("ses_scriptmarkerseed");
    for (n, prompt) in [
        "TOOL_TURN seed a tool result.",
        "THINK_USAGE seed reasoning.",
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("seed-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan(&["aft", "prefrontal-core"]);
        }
        let status = rig.turn(&seed, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let native = rig
        .runner
        .session(&seed.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let listed = server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let templates: Vec<Value> = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
        .cloned()
        .collect();
    assert!(templates
        .iter()
        .any(|row| row.to_string().contains("\"tool\"")));
    assert!(templates
        .iter()
        .any(|row| row.to_string().contains("\"reasoning\"")));
    let mut rows = Vec::new();
    for n in 0..size {
        let mut row = templates[n % templates.len()].clone();
        row.as_object_mut().unwrap().remove("metadata");
        replace_strings(&mut row, &native, id);
        replace_strings(&mut row, "call_probe", &format!("call_moved_{n}"));
        row["id"] = json!(format!(
            "msg_{:012x}MOVEmarkerxxxx",
            (1_780_000_000_000u64 + n as u64) * 0x1000
        ));
        row["time"]["created"] = json!(1_780_000_000_000u64 + n as u64 * 10);
        if row["type"] == "assistant" {
            row["time"]["completed"] = row["time"]["created"].clone();
        }
        mark_texts(&mut row, &format!("OLD_MOVED_ROW_{n:02}"));
        rows.push(row);
    }
    let mut newest = templates
        .iter()
        .find(|row| row["type"] == "user")
        .unwrap()
        .clone();
    newest.as_object_mut().unwrap().remove("metadata");
    replace_strings(&mut newest, &native, id);
    newest["id"] = json!("msg_000000000001MOVEmarkerxxxx");
    newest["text"] = json!(NEWEST);
    newest["time"]["created"] = json!(1_780_000_000_000u64 + size as u64 * 10);
    rows.push(newest);
    let mut info = server_api(
        rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {
        "directory": rig.root.join(format!("project-{id}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(id);
    let imported = server_api(
        rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": rows})),
    );
    assert_eq!(imported["data"]["id"], id, "{imported}");
    rows
}

/// Match writer.py's before-newest placement: the marker takes the newest row's seq,
/// that row moves one place, and future server events start above both. No keepID means
/// OpenCode need not read any earlier row to build its checkpoint message.
fn script_marker(rig: &Rig, id: &str, through: &str, newest: &str) -> String {
    let mut db = server_store(rig);
    let tx = db.transaction().unwrap();
    let seq: i64 = tx
        .query_row(
            "SELECT seq FROM session_message WHERE id=?1",
            [newest],
            |r| r.get(0),
        )
        .unwrap();
    let created: i64 = tx
        .query_row(
            "SELECT time_created+1 FROM session_message WHERE id=?1",
            [through],
            |r| r.get(0),
        )
        .unwrap();
    let marker = "msg_000000000002MOVEmarkerxxxx";
    let data = json!({"metadata": {"cortexkit_checkpoint": {
        "checkpoint": CHECKPOINT, "session": id, "through": through}},
        "time": {"created": created}, "status": "completed", "reason": "manual",
        "model": {"id": "probe", "providerID": "probe"}, "summary": SUMMARY});
    tx.execute(
        "UPDATE session_message SET seq=?1 WHERE id=?2",
        rusqlite::params![seq + 1, newest],
    )
    .unwrap();
    tx.execute("INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data) VALUES(?1,?2,'compaction',?3,?4,?4,?5)",
        rusqlite::params![marker,id,seq,created,data.to_string()]).unwrap();
    tx.execute(
        "UPDATE event_sequence SET seq=max(seq,?1) WHERE aggregate_id=?2",
        rusqlite::params![seq + 1, id],
    )
    .unwrap();
    tx.commit().unwrap();
    marker.into()
}

fn install_view(rig: &Rig, mc: &Arc<super::super::test_providers::Mc>, id: &str, through: &str) {
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec![HEAD.into()]),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.into(),
                },
            ),
        ],
    );
    let input = rig.root.join("moved-view-input.json");
    std::fs::write(
        &input,
        json!({"view": view, "tag_checkpoint": CHECKPOINT}).to_string(),
    )
    .unwrap();
    assert_eq!(
        crate::moved_view::run(vec![
            "--data".into(),
            rig.root.clone().into_os_string(),
            "--session".into(),
            id.into(),
            "--from".into(),
            input.into_os_string()
        ]),
        0
    );
    super::super::test_providers::attach_with_moved_views(
        &rig.runner,
        &rig.store,
        mc,
        Some(rig.root.join("moved-views")),
    );
}

/// The script's marker stands for the moved view's cut, so the runner takes it as that
/// view's marker and never asks the host for a second one there: the session holds
/// exactly one compaction row, the script's.
fn one_marker(rows: &[Value], when: &str) {
    let markers: Vec<&Value> = rows
        .iter()
        .filter(|row| row["type"] == "compaction")
        .map(|row| &row["id"])
        .collect();
    assert_eq!(
        markers,
        vec![&json!("msg_000000000002MOVEmarkerxxxx")],
        "{when}: the host was asked for a marker where the script's already stands"
    );
}

fn rows_on_server(rig: &Rig, id: &str, label: &str) -> Vec<Value> {
    let mut path = format!("/api/session/{id}/message?order=asc&limit=200");
    let mut rows = Vec::new();
    loop {
        let listed = server_api(rig, "GET", &path, None);
        rows.extend(listed["data"].as_array().unwrap().iter().cloned());
        let Some(next) = listed["cursor"]["next"].as_str() else {
            break;
        };
        path = format!("/api/session/{id}/message?limit=200&cursor={next}");
    }
    let positions: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(n, row)| {
            json!({
        "position": n, "id": row["id"], "type": row["type"], "status": row["status"],
        "checkpoint": row["metadata"]["cortexkit_checkpoint"]})
        })
        .collect();
    eprintln!(
        "MOVED_ROWS {label} compactions={} total_rows={}",
        rows.iter().filter(|r| r["type"] == "compaction").count(),
        rows.len()
    );
    for position in positions {
        eprintln!("MOVED_ROW {label} {position}");
    }
    rows
}

fn requests(label: &str, requests: &[recorded::Request]) {
    eprintln!("MOVED_HTTP {label} count={}", requests.len());
    for request in requests {
        eprintln!(
            "MOVED_HTTP {label} {} {} reply_bytes={:?}",
            request.method, request.path, request.reply_bytes
        );
    }
}

async fn recorded_steps(root: &std::path::Path, id: &str, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut files: Vec<_> = std::fs::read_dir(root.join(id))
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect();
        files.sort();
        if files.len() >= count {
            return files
                .iter()
                .map(|path| serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap())
                .collect();
        }
        assert!(
            Instant::now() < deadline,
            "only {} of {count} plugin records arrived",
            files.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn wire_shape(request: &Value) -> Value {
    json!({"bytes": request["body"].to_string().len(), "messages": request["body"]["messages"]
        .as_array().unwrap().iter().map(|message| json!({"role": message["role"],
            "bytes": message.to_string().len()})).collect::<Vec<_>>()})
}

fn excludes_history(request: &Value) {
    let text = request["body"]["messages"].to_string();
    assert!(
        !text.contains("OLD_MOVED_ROW_"),
        "pre-cut text reached the model: {text}"
    );
    assert!(
        !text.contains(SUMMARY),
        "the script's summary replaced the provider's view: {text}"
    );
    assert!(
        text.contains(HEAD) && text.contains(NEWEST),
        "the view or retained message is missing: {text}"
    );
}

/// Wait for the provider's first notice and an idle host with no outstanding marker.
/// Observe marker counts rather than pinning them: the request prefix is the contract.
async fn idle(rig: &Rig, binding: &super::super::Binding, mc: &super::super::test_providers::Mc) {
    let reference = binding.session_ref().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status = rig.call(binding, "run.status", json!({})).await;
        let awaited = rig
            .runner
            .compaction()
            .unwrap()
            .sessions
            .awaited_marker(&reference)
            .unwrap();
        if status["state"] == "idle"
            && awaited.is_none()
            && !mc.calls_to("compaction.notice").is_empty()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "session did not settle: {status}; marker={awaited:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[derive(Debug)]
struct Reads {
    non_driver: Vec<Value>,
    received_rows_bound: u64,
    poll_rows_bound: u64,
}

fn query<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    path.split_once('?')?.1.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then_some(value)
    })
}

/// The limit is a bound on the actual reply, even when a page straddles the cut.
/// Descending continuation would make that bound grow with the old history's size.
fn bounded_reads(first_http: &[recorded::Request], size: usize) -> Reads {
    let mut non_driver = Vec::new();
    let mut received_rows_bound = 0;
    let mut poll_rows_bound = 0;
    for request in first_http {
        if request.method != "GET"
            || !request
                .path
                .split('?')
                .next()
                .unwrap()
                .ends_with("/message")
        {
            continue;
        }
        let limit: u64 = query(&request.path, "limit")
            .expect("a list without a limit")
            .parse()
            .unwrap();
        assert!((1..=200).contains(&limit), "unbounded list: {request:?}");
        let cursor: Option<Value> = query(&request.path, "cursor").map(|text| {
            serde_json::from_slice(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(text)
                    .unwrap(),
            )
            .unwrap()
        });
        if let Some(cursor) = &cursor {
            assert_ne!(
                cursor["order"], "desc",
                "a first-turn read continued into older history: {request:?}"
            );
        }
        if limit == 8 {
            assert!(
                cursor.is_none() && query(&request.path, "order") == Some("desc"),
                "driver poll walked old history: {request:?}"
            );
            poll_rows_bound = poll_rows_bound.max(limit);
            requests(
                &format!("history-{size}-driver-poll"),
                std::slice::from_ref(request),
            );
        } else {
            let shape = json!({"limit": limit, "order": query(&request.path, "order"),
                "cursor_order": cursor.as_ref().map(|c| c["order"].clone()),
                "cursor_direction": cursor.as_ref().map(|c| c["direction"].clone())});
            received_rows_bound += limit;
            non_driver.push(shape);
            requests(
                &format!("history-{size}-non-driver"),
                std::slice::from_ref(request),
            );
        }
    }
    eprintln!("MOVED_BOUNDS history={size} non_driver={} received_rows_upper_bound={received_rows_bound} driver_rows_per_poll_upper_bound={poll_rows_bound}", json!(non_driver));
    Reads {
        non_driver,
        received_rows_bound,
        poll_rows_bound,
    }
}

async fn moved_turn(with_marker: bool, size: usize, reports: &Reports) -> Option<Reads> {
    let label = if with_marker {
        "real-opencode2-script-marker"
    } else {
        "real-opencode2-script-no-marker"
    };
    let id = "ses_movedscriptmarker";
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with(label, Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "MOVED_TOOL_RESULT"}]}),
    );
    let records = rig.root.join("script-marker-step-records");
    // Install the switch before any model request: the plugin caches its absence too.
    std::fs::write(
        rig.root
            .join("opencode2-server/state/thalamus-step-records.json"),
        json!({"until_ms": u64::MAX/2, "dir": records, "sessions": [id]}).to_string(),
    )
    .unwrap();
    let rows = history(&rig, id, size).await;
    let through = rows[rows.len() - 2]["id"].as_str().unwrap();
    let newest = rows.last().unwrap()["id"].as_str().unwrap();
    if with_marker {
        let marker = script_marker(&rig, id, through, newest);
        eprintln!("MOVED_SCRIPT id={marker} through={through} checkpoint={CHECKPOINT}");
    }
    install_view(&rig, &mc, id, through);
    let binding = rig.binding(id);
    let reference = binding.session_ref().unwrap();
    assert!(
        rig.runner.session(&reference).unwrap().is_none(),
        "the moved head already belongs to the runner"
    );
    let recorder = recorded::session(id);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({
        "send_id": "moved-start", "plan": managed(), "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id": "moved-adopt", "plan": managed()}),
    )
    .await;
    rig.running.host().bring_in(id).await.unwrap();
    let attach_end = recorder.requests().len();
    requests("attach-intake", &recorder.requests()[..attach_end]);
    let before = rig.captures().len();
    let report_start = reports.0.lock().unwrap().len();
    let status = rig
        .turn(&binding, json!({"prompt": FIRST, "send_id": "moved-first"}))
        .await;
    let first_end = recorder.requests().len();
    let first_http = recorder.requests()[attach_end..first_end].to_vec();
    requests("first-turn", &first_http);
    eprintln!("MOVED_STATUS marker={with_marker} {status}");
    let captures = rig.captures();
    for (n, request) in captures[before..].iter().enumerate() {
        eprintln!(
            "MOVED_WIRE marker={with_marker} request={} {}",
            n + 1,
            wire_shape(request)
        );
    }
    assert_eq!(status["state"], "completed", "first moved turn: {status}");
    let steps = recorded_steps(&records, id, captures.len() - before).await;
    eprintln!(
        "MOVED_COMPARISON marker={with_marker} request1_bytes={} hook_rows={}",
        captures[before]["body"].to_string().len(),
        steps[0]["rows"].as_array().unwrap().len()
    );
    if !with_marker {
        rig.running.shutdown().await;
        return None;
    }
    let hook_rows = steps[0]["rows"].as_array().unwrap();
    assert_eq!(hook_rows[0]["type"], "compaction");
    assert_eq!(hook_rows[0]["id"], "msg_000000000002MOVEmarkerxxxx");
    assert_eq!(hook_rows[0]["summary"], SUMMARY);
    assert_eq!(
        hook_rows[0]["metadata"]["cortexkit_checkpoint"],
        json!({
        "checkpoint": CHECKPOINT, "session": id, "through": through})
    );
    assert!(hook_rows[0]["metadata"]["keepID"].is_null());
    assert!(
        !steps[0]["rows"].to_string().contains("OLD_MOVED_ROW_"),
        "OpenCode handed the hook pre-cut history despite the script's marker"
    );
    assert_eq!(
        captures.len() - before,
        2,
        "the tool turn must make exactly two requests"
    );
    for record in &steps {
        assert!(
            record["surface"]["refused"].is_null(),
            "a step was refused: {record}"
        );
    }
    let first = &captures[before];
    let second = &captures[before + 1];
    excludes_history(first);
    excludes_history(second);
    let messages = first["body"]["messages"].as_array().unwrap();
    let head = messages
        .iter()
        .position(|m| m.to_string().contains(HEAD))
        .unwrap();
    let retained = messages
        .iter()
        .position(|m| m.to_string().contains(NEWEST))
        .unwrap();
    let prompt = messages
        .iter()
        .position(|m| m.to_string().contains(FIRST))
        .unwrap();
    assert!(
        head < retained && retained < prompt,
        "head/newest/prompt order: {messages:?}"
    );
    assert_eq!(
        messages.len() - head,
        3,
        "unexpected history alongside head/newest/prompt: {messages:?}"
    );
    assert!(
        messages[retained]
            .to_string()
            .contains(&format!("\u{a7}{}\u{a7}", CHECKPOINT + 1)),
        "the first retained part does not follow the checkpoint: {}",
        messages[retained]
    );
    let texts = rig.captured_messages();
    assert_eq!(
        &texts[before + 1][..texts[before].len()],
        &texts[before],
        "request 2 changed request 1's prefix"
    );
    let added = &second["body"]["messages"].as_array().unwrap()[messages.len()..];
    assert_eq!(
        added.len(),
        2,
        "request 2 must add only a tool call and result: {added:?}"
    );
    assert_eq!(added[0]["role"], "assistant");
    assert_eq!(added[0]["tool_calls"].as_array().unwrap().len(), 1);
    assert_eq!(added[1]["role"], "tool");
    assert_eq!(added[0]["tool_calls"][0]["id"], added[1]["tool_call_id"]);
    assert!(added[1]["content"]
        .to_string()
        .contains("MOVED_TOOL_RESULT"));
    idle(&rig, &binding, &mc).await;
    let after_first = rows_on_server(&rig, id, &format!("history-{size}-after-first-idle"));
    one_marker(&after_first, "after the first turn");
    let compared: Vec<_> = reports
        .0
        .lock()
        .unwrap()
        .iter()
        .skip(report_start)
        .filter(|fields| fields.get("session").is_some_and(|s| s == id))
        .cloned()
        .collect();
    eprintln!("MOVED_NUMBER_REPORTS {}", json!(compared));
    // The module compares the plugin's count with its own on every request that asks it.
    // With unasked requests on, the turn's second request goes out without asking, so
    // only the first is compared.
    let asked_requests = if std::env::var_os("THALAMUS_UNASKED_STEPS").is_some() {
        1
    } else {
        2
    };
    assert!(
        compared
            .iter()
            .filter(|f| f.get("message").is_some_and(|m| m == "step numbers"))
            .count()
            >= asked_requests,
        "the asked requests did not compare numbers: {compared:?}"
    );
    assert!(
        !compared
            .iter()
            .any(|f| f.get("message").is_some_and(|m| m == "step numbers differ")),
        "the plugin's count differs from the module: {compared:?}"
    );
    let after_first = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": SECOND, "send_id": "moved-second"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "second moved turn: {status}");
    let captures = rig.captures();
    let next = &captures[after_first];
    eprintln!("MOVED_WIRE second-turn {}", wire_shape(next));
    excludes_history(next);
    let texts = rig.captured_messages();
    assert_eq!(
        &texts[after_first][..texts[before + 1].len()],
        &texts[before + 1],
        "the new marker changed the cached prefix through request 2's content"
    );
    idle(&rig, &binding, &mc).await;
    let after_second = rows_on_server(&rig, id, &format!("history-{size}-after-second-idle"));
    one_marker(&after_second, "after the second turn");

    let reads = bounded_reads(&first_http, size);
    rig.running.shutdown().await;
    Some(reads)
}

/// A hand-written checkpoint must not substitute its summary for the provider's view;
/// the module's later marker must preserve both numbering and the provider cache prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_head_with_a_script_marker() {
    let reports = Reports::default();
    let subscriber = tracing_subscriber::registry().with(reports.clone()).with(
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_test_writer()
            .with_filter(tracing_subscriber::filter::LevelFilter::INFO),
    );
    tracing::subscriber::set_global_default(subscriber)
        .expect("run this real-host proof in its own nextest process");
    let small = moved_turn(true, 40, &reports).await.unwrap();
    let large = moved_turn(true, 600, &reports).await.unwrap();
    assert_eq!(
        small.non_driver, large.non_driver,
        "first-turn reads grew with pre-cut history"
    );
    assert_eq!(
        small.non_driver,
        [
            json!({"limit": 200, "order": "desc", "cursor_order": null, "cursor_direction": null}),
            json!({"limit": 9, "order": null, "cursor_order": "asc", "cursor_direction": "next"}),
        ]
    );
    assert_eq!(small.received_rows_bound, 209);
    assert_eq!(large.received_rows_bound, small.received_rows_bound);
    // Driver polls are event-driven, so their count varies with scheduling. Their
    // newest-only shape and per-poll row bound, not the poll count, must stay fixed.
    assert!(large.poll_rows_bound <= small.poll_rows_bound);
    moved_turn(false, 40, &reports).await;
}
