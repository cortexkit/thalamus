//! Measure refusal fallback through the real Claude Code host and gateway using a loopback model.
//! Set `THALAMUS_CC_REFUSAL_REPORT` to keep the wire, journal and runner evidence as JSON.

use super::*;
use crate::claude_code::gateway::tests::Reply;
#[cfg(unix)]
use std::time::{Duration, Instant};

pub(super) const ORIGINAL: &str = "claude-fable-5-2";
#[cfg(unix)]
const TARGET: &str = "claude-opus-4-8";
pub(super) const CREDIT: &str = "standin-refusal-credit";
// Sample recording needs a Fable model whose context and output limits the host lists.
#[cfg(unix)]
const SAMPLE_MODEL: &str = "claude-fable-5";

// The stock cases forward stdin and stdout unchanged. The diagnostic cases additionally
// declare dialog support at initialization and answer only a dialog Claude Code requests.
#[cfg(unix)]
const TAP: &str = r#"
import json, os, subprocess, sys, threading, time

if sys.argv[1:] == ['--version']:
    os.execv(executable, [executable, '--version'])
args = sys.argv[1:]
if sdk:
    args += ['--debug-file', root + '/claude-debug.log']
if aliases:
    os.environ['ANTHROPIC_DEFAULT_FABLE_MODEL'] = original
    os.environ['ANTHROPIC_DEFAULT_OPUS_MODEL'] = target
child = subprocess.Popen([executable, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
lock = threading.Lock()

def record(stream, line):
    with open(root + '/' + stream + '.jsonl', 'a') as out:
        out.write(json.dumps({'at_ms': time.time_ns() // 1000000, 'line': line.decode()}) + '\n')

def send(line):
    with lock:
        if not child.stdin.closed:
            record('stdin', line)
            child.stdin.write(line)
            child.stdin.flush()

def inject(frame):
    send((json.dumps(frame, separators=(',', ':')) + '\n').encode())

def input_loop():
    try:
        for line in sys.stdin.buffer:
            send(line)
    except BrokenPipeError:
        pass
    finally:
        with lock:
            child.stdin.close()

if sdk:
    inject({'type':'control_request', 'request_id':'probe-init', 'request':{
        'subtype':'initialize', 'supportedDialogKinds':['refusal_fallback_prompt']}})
threading.Thread(target=input_loop, daemon=True).start()
for line in child.stdout:
    record('stdout', line)
    sys.stdout.buffer.write(line)
    sys.stdout.buffer.flush()
    frame = json.loads(line)
    if (choice and frame.get('type') == 'control_request'
            and frame.get('request', {}).get('dialog_kind') == 'refusal_fallback_prompt'):
        inject({'type':'control_response', 'response':{'subtype':'success',
            'request_id':frame['request_id'], 'response':{'behavior':'completed','result':choice}}})
sys.exit(child.wait())
"#;

#[cfg(unix)]
fn executable_tap(root: &Path, sdk: bool, aliases: bool, choice: Option<&str>) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(root).unwrap();
    let path = root.join("tap-claude");
    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    let choice = choice.unwrap_or_default();
    let sdk = if sdk { "True" } else { "False" };
    let aliases = if aliases { "True" } else { "False" };
    std::fs::write(
        &path,
        format!("#!/usr/bin/env python3\nexecutable = {executable:?}\nroot = {root:?}\nsdk = {sdk}\naliases = {aliases}\nchoice = {choice:?}\noriginal = {ORIGINAL:?}\ntarget = {TARGET:?}\n{TAP}"),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

pub(super) enum Answer {
    Normal(&'static str),
    Refuse {
        model: &'static str,
        category: &'static str,
        token: Option<&'static str>,
    },
}

pub(super) fn reply(label: &str, answer: Answer) -> Reply {
    let (served_model, text, stop, details, read, write) = match answer {
        Answer::Normal(model) => (model, "Stand-in answer.", "end_turn", Value::Null, 0, 12),
        Answer::Refuse {
            model,
            category,
            token,
        } => (
            model,
            "Stand-in declined.",
            "refusal",
            json!({"type":"refusal", "category":category, "explanation":null,
                "fallback_credit_token":token, "fallback_has_prefill_claim":token.map(|_| true),
                "recommended_model":null}),
            if token.is_some() { 12 } else { 0 },
            0,
        ),
    };
    let events = [
        json!({"type":"message_start", "message":{"type":"message", "id":format!("msg_{label}"),
            "role":"assistant", "model":served_model, "content":[], "stop_reason":null,
            "stop_sequence":null, "stop_details":null, "usage":{"input_tokens":17,
            "output_tokens":1, "cache_read_input_tokens":read, "cache_creation_input_tokens":write}}}),
        json!({"type":"content_block_start", "index":0, "content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta", "index":0, "delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop", "index":0}),
        json!({"type":"message_delta", "delta":{"stop_reason":stop,"stop_sequence":null,
            "stop_details":details}, "usage":{"output_tokens":6,"fallback_credit":null}}),
        json!({"type":"message_stop"}),
    ];
    Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".into()),
            ("request-id", format!("req_{label}")),
            ("anthropic-ratelimit-unified-status", "allowed".into()),
        ],
        body: events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes(),
    }
}

#[cfg(unix)]
fn queue(routed: &Routed, label: &str, answer: Answer, evidence: &mut Vec<Value>) {
    let reply = reply(label, answer);
    evidence.push(json!({"status":reply.status, "headers":reply.headers,
        "sse":std::str::from_utf8(&reply.body).unwrap()}));
    routed.answer([reply]);
}

#[cfg(unix)]
fn payer_rows(payer: &crate::payer::Payer) -> Vec<Value> {
    payer.store().with_read(|connection| {
        connection.prepare(
            "SELECT request_kind, step_ref, harness, session, auth_selection, account_ref,
                    charge_basis, usage_json, recorded_at_ms FROM payer_record ORDER BY seq",
        )?.query_map([], |row| {
            Ok(json!({"request_kind":row.get::<_, String>(0)?, "step_ref":row.get::<_, Option<String>>(1)?,
                "harness":row.get::<_, String>(2)?, "session":row.get::<_, String>(3)?,
                "auth_selection":row.get::<_, String>(4)?, "account_ref":row.get::<_, Option<String>>(5)?,
                "charge_basis":row.get::<_, Option<String>>(6)?, "usage_json":row.get::<_, Option<String>>(7)?,
                "recorded_at_ms":row.get::<_, i64>(8)?}))
        })?.collect()
    }).unwrap()
}

#[cfg(unix)]
fn frames(root: &Path, stream: &str) -> Vec<Value> {
    std::fs::read_to_string(root.join(format!("{stream}.jsonl")))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

#[cfg(unix)]
fn has_dialog(root: &Path) -> bool {
    frames(root, "stdout").iter().any(|row| {
        let frame: Value = serde_json::from_str(row["line"].as_str().unwrap()).unwrap();
        frame["type"] == "control_request"
            && frame["request"]["dialog_kind"] == "refusal_fallback_prompt"
    })
}

#[cfg(unix)]
async fn turn(
    rig: &Rig,
    binding: &crate::runner::Binding,
    label: &str,
    first: Option<(Value, &str)>,
) -> Value {
    let mut send = json!({"send_id":label, "prompt":format!("Stand-in prompt: {label}.")});
    if let Some((plan, model)) = first {
        send["model"] = json!({"provider":"anthropic","model":model});
        send["plan"] = plan;
    }
    let before = Instant::now();
    let run = rig.start_run(binding, send).await;
    let (status, timed_out) = loop {
        let status = rig.call(binding, "run.status", json!({"run_id":run})).await;
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            break (status, false);
        }
        let limit = if has_dialog(&rig.root) { 75 } else { 12 };
        if before.elapsed() >= Duration::from_secs(limit) {
            break (status, true);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let elapsed_ms = before.elapsed().as_millis() as u64;
    let result = if timed_out {
        Value::Null
    } else {
        rig.call(binding, "run.result", json!({"run_id":run})).await
    };
    json!({"turn":label, "run_id":run, "elapsed_ms":elapsed_ms, "observation_limit_reached":timed_out,
        "status":status, "result":result})
}

#[cfg(unix)]
async fn safety_note_reads(rig: &Rig, binding: &crate::runner::Binding) -> (Value, Value) {
    let page = rig
        .call(
            binding,
            "session.read",
            json!({
                "from_ordinal": 1, "limit": 50, "include_display_facts": true
            }),
        )
        .await;
    let expected = json!([{"part": "0", "host_code": "safety_stop_note"}]);
    let note = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["host_parts"] == expected)
        .unwrap_or_else(|| panic!("missing safety_stop_note in session.read: {page}"));
    let display = rig
        .call(
            binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let row = &display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == note["mid"])
        .unwrap()["row"];
    let part = &row["parts"][0];
    assert_eq!(part["part"], "0", "{row}");
    assert_eq!(part["host"], true, "{row}");
    assert_eq!(part["host_code"], "safety_stop_note", "{row}");
    let text = part["text"].as_str().unwrap();
    let bare = match real_claude_version() {
        "2.1.330" => text,
        "2.1.331" | "2.1.332" | "2.1.335" | "2.1.336" | "2.1.337" | "2.1.341" | "2.1.346"
        | "2.1.347" | "2.1.348" | "2.1.349" | "2.1.350" | "2.1.351" | "2.1.352" | "2.1.353"
        | "2.1.354" | "2.1.355" | "2.1.356" | "2.1.357" | "2.1.358" => text
            .strip_prefix("<system-reminder>\n")
            .and_then(|text| text.strip_suffix("\n</system-reminder>"))
            .unwrap_or_else(|| panic!("not a wrapped safety note: {row}")),
        version => panic!("no safety-note wire expectation for {version}"),
    };
    assert!(
        bare.starts_with("Your response above was stopped by a safety classifier —"),
        "{row}"
    );
    (note.clone(), row.clone())
}

#[cfg(unix)]
async fn record_safety_note_citation(
    rig: &Rig,
    routed: &Routed,
    binding: &crate::runner::Binding,
    note: &Value,
    row: &Value,
) {
    routed.answer([
        super::structured_output::tool_reply(
            "cite",
            &[("mcp__thalamus__echo", json!({"text": "citation"}))],
        ),
        reply("cited", Answer::Normal(SAMPLE_MODEL)),
    ]);
    let cited = turn(rig, binding, "cite", None).await;
    assert_eq!(cited["status"]["state"], "completed", "{cited}");
    let requests = received(routed);
    let citing = &requests[requests.len() - 2];
    let tag = super::attest::tag_in(citing, row["parts"][0]["text"].as_str().unwrap());
    let page = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let key = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "msg_cite")
        .unwrap()["tool_calls"][0]["call_key"]
        .as_str()
        .unwrap();
    let tag = rig
        .call(
            binding,
            "session.read",
            json!({"tag": tag, "call_key": key}),
        )
        .await;
    assert_eq!(tag["host"], true, "{tag}");
    assert_eq!(tag["host_code"], "safety_stop_note", "{tag}");
    assert_eq!(tag["entry"], *note, "{tag}");
    super::super::host_parts::record_host_text_samples("claude-code", note, row, &tag);
}

#[cfg(unix)]
async fn measure(label: &str, sdk: bool, aliases: bool, choice: Option<&str>) -> Value {
    let root = crate::tests::scratch::scratch(&format!("real-cc-refusal-{label}"));
    let executable = executable_tap(&root, sdk, aliases, choice);
    let rig = Rig::start_running(root, None, &json!({}), executable).await;
    let routed = rig.route_through_gateway().await;
    let payer = crate::payer::Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let publisher = crate::session_events::Publisher::open(
        rig.store.clone(),
        &crate::health::Health::default(),
    )
    .unwrap();
    rig.runner.set_step_publisher(publisher.clone());
    rig.runner.set_step_message_id(true);
    let binding = rig.binding(&format!("cc-refusal-{label}"));
    let mut replies = Vec::new();
    let mut turns = Vec::new();

    let cold = label == "cold-null";
    // The measurement uses Claude Code's ordinary request path. Only sample capture
    // needs a compaction provider so a later model call can cite a real shown number.
    let record = label == "warm-unmodified-host"
        && std::env::var_os("THALAMUS_HOST_TEXT_SAMPLE_DIR").is_some();
    let mut first_plan = plan();
    if record {
        use crate::runner::test_providers::{attach_to_runner, Mc};
        attach_to_runner(&rig.runner, &rig.store, &Arc::new(Mc::default()));
        first_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let original = if record { SAMPLE_MODEL } else { ORIGINAL };
    let mut first = Some((first_plan, original));
    if !cold {
        queue(&routed, "warm", Answer::Normal(original), &mut replies);
        let warm = turn(&rig, &binding, "warm", first.take()).await;
        assert_eq!(warm["status"]["state"], "completed", "{warm}");
        assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);
        turns.push(warm);
    }
    let answer = if label == "server-model-differs" {
        Answer::Normal(TARGET)
    } else {
        Answer::Refuse {
            model: original,
            category: if label == "warm-unmapped" {
                "safety"
            } else {
                "cyber"
            },
            token: (!cold).then_some(CREDIT),
        }
    };
    queue(&routed, "measured", answer, &mut replies);
    queue(&routed, "retry", Answer::Normal(original), &mut replies);
    let measured = turn(&rig, &binding, "measured", first.take()).await;
    assert!(routed.upstream.received.lock().unwrap().len() > usize::from(!cold));
    let blocked = measured["observation_limit_reached"] == true;
    turns.push(measured);
    if !blocked {
        if routed
            .upstream
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .is_some()
        {
            replies.pop();
        }
        queue(&routed, "next", Answer::Normal(original), &mut replies);
        turns.push(turn(&rig, &binding, "next", None).await);
    }

    // Allow the journal tailer and payer outbox to ingest the final provider answer.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let reference = binding.session_ref().unwrap();
    let journal = std::fs::read_to_string(super::media::session_file(&rig, &reference)).unwrap();
    let requests = routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .map(|got| {
            json!({"path":got.path,"headers":got.headers.iter().map(|(name,value)|
            (name.as_str(), value.to_str().unwrap())).collect::<Vec<_>>(),
            "body":std::str::from_utf8(&got.body).unwrap()})
        })
        .collect::<Vec<_>>();
    let notices = publisher
        .pending_for_test(0)
        .await
        .iter()
        .map(|notice| json!({"event":notice.event_name,"body":notice.body}))
        .collect::<Vec<_>>();
    let payer_rows = payer_rows(&payer);
    if label == "warm-unmodified-host" {
        let measured = &turns[1];
        let run = measured["run_id"].as_str().unwrap();
        let owners = rig.runner.entry_runs(&reference);
        for mid in ["msg_measured", "msg_retry"] {
            assert_eq!(
                owners
                    .iter()
                    .find(|(id, _)| id == mid)
                    .and_then(|(_, owner)| owner.as_deref()),
                Some(run),
                "{mid} must belong to the measured run: {owners:?}"
            );
        }
        let steps: Vec<Value> = notices
            .iter()
            .filter(|notice| notice["event"] == "step.finished")
            .map(|notice| serde_json::from_str(notice["body"].as_str().unwrap()).unwrap())
            .filter(|body: &Value| body["run_id"] == run)
            .collect();
        let events: Vec<_> = steps
            .iter()
            .map(|body| {
                (
                    &body["step_id"],
                    &body["harness_step_ref"],
                    &body["finish_reason"],
                )
            })
            .collect();
        assert_eq!(
            events,
            [
                (
                    &json!("msg_measured"),
                    &json!("req_measured"),
                    &json!("content_filter")
                ),
                (&json!("msg_retry"), &json!("req_retry"), &json!("stop")),
            ]
        );
        assert_eq!(measured["status"]["state"], "completed", "{measured}");
        assert_eq!(measured["status"]["finish"], "stop", "{measured}");
        assert_eq!(
            measured["status"]["final_step_finish_reason"], "end_turn",
            "{measured}"
        );
        assert_eq!(
            measured["result"]["final_message"]["mid"], "msg_retry",
            "{measured}"
        );
        assert_eq!(
            measured["result"]["final_message"]["text"], "Stand-in answer.",
            "{measured}"
        );
        let usage = &measured["status"]["usage"];
        assert_eq!(usage, &measured["result"]["usage"]);
        for (key, value) in [
            ("steps", 2),
            ("input_tokens", 34),
            ("output_tokens", 12),
            ("cached_input_tokens", 12),
            ("cache_write_tokens", 12),
        ] {
            assert_eq!(usage[key], value, "{key}: {usage}");
        }
        let paid: Vec<_> = payer_rows
            .iter()
            .filter(|row| matches!(row["step_ref"].as_str(), Some("req_measured" | "req_retry")))
            .map(|row| {
                (
                    row["step_ref"].as_str().unwrap(),
                    row["request_kind"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(paid, [("req_measured", "main"), ("req_retry", "main")]);
        // The retry's request ends with Claude Code's own note, which no send wrote: it is
        // planned as a step of the running turn, never as a run's first request.
        assert_eq!(
            crate::claude_code::host::CONTINUATIONS
                .lock()
                .unwrap()
                .get(&reference)
                .copied(),
            Some(1),
            "the retry's request waited for a run start"
        );
        let (note, row) = safety_note_reads(&rig, &binding).await;
        let note_mid = note["mid"].as_str().unwrap();
        assert_eq!(
            owners
                .iter()
                .find(|(mid, _)| mid == note_mid)
                .and_then(|(_, owner)| owner.as_deref()),
            Some(run),
            "the host's safety note must belong to the measured run: {owners:?}"
        );
        if record {
            record_safety_note_citation(&rig, &routed, &binding, &note, &row).await;
        }
    }
    let debug = std::fs::read_to_string(rig.root.join("claude-debug.log")).unwrap_or_default();
    let refusal_debug = debug
        .lines()
        .filter(|line| {
            let lower = line.to_ascii_lowercase();
            lower.contains("refusal fallback")
                || lower.contains("refusal_fallback")
                || lower.contains("fallback_credit")
        })
        .collect::<Vec<_>>();
    let evidence = json!({"case":label, "declares_dialog":sdk, "provider_model_aliases":aliases,
        "choice":choice, "turns":turns, "claude_debug_refusal_lines":refusal_debug,
        "stdin":frames(&rig.root, "stdin"), "stdout":frames(&rig.root, "stdout"),
        "scripted_replies":replies,"requests_at_upstream":requests,
        "session_file_jsonl":journal,"notices":notices,"payer_rows":payer_rows,
        "process_starts":rig.host.process_starts(&reference)});
    rig.host.shutdown().await;
    rig.watcher.abort();
    evidence
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_content_refusal_at_the_end_of_a_turn_fails_the_run() {
    let root = crate::tests::scratch::scratch("real-cc-content-refusal");
    let executable = executable_tap(&root, false, false, None);
    let rig = Rig::start_running(root, None, &json!({}), executable).await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-content-refusal");
    let model = "claude-opus-5-5";
    routed.answer(
        [
            "refused",
            "refused_again",
            "refused_third",
            "refused_fourth",
        ]
        .map(|id| {
            reply(
                id,
                Answer::Refuse {
                    model,
                    category: "bio",
                    token: None,
                },
            )
        })
        .into_iter()
        .chain([reply("ordinary", Answer::Normal(model))]),
    );
    let ended = turn(&rig, &binding, "content-refusal", Some((plan(), model))).await;
    let result_event = frames(&rig.root, "stdout")
        .iter()
        .map(|row| serde_json::from_str::<Value>(row["line"].as_str().unwrap()).unwrap())
        .find(|event| event["type"] == "result")
        .unwrap_or(Value::Null);
    crate::tests::record_refusal("claude-code", &rig.runner, &binding, &ended["status"]).await;
    let error = &ended["result"]["error"];
    let cause = &error["detail"]["causes"][0];
    let requests = received(&routed).len();
    assert_eq!(
        result_event["stop_reason"], "refusal",
        "{requests} requests: {result_event}: {ended}"
    );
    assert_eq!(
        ended["status"]["state"], "error",
        "{requests} requests: {result_event}: {ended}"
    );
    assert_eq!(error["class"], "permanent", "{ended}");
    assert_eq!(error["provider_code"], "content_filter", "{ended}");
    assert_eq!(error["message"], result_event["result"], "{ended}");
    assert_eq!(cause["code"], "content_refused", "{ended}");
    assert_eq!(cause["values"]["about"], "biology", "{ended}");
    // Claude Code makes its own safety continuations before reporting the refusal.
    assert_eq!(requests, 3, "{result_event}");
    println!("Claude terminal refusal after {requests} request(s): {result_event}");
    rig.host.shutdown().await;
    rig.watcher.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_claude_code_refusal_fallback_probe() {
    let only = std::env::var("THALAMUS_CC_REFUSAL_ONLY").ok();
    let mut report = Vec::new();
    for (label, sdk, aliases, choice) in [
        ("cold-null", false, false, None),
        ("warm-unmodified-host", false, false, None),
        ("warm-unmapped", false, false, None),
        ("sdk-initialize-only", true, false, None),
        ("sdk-unanswered", true, true, None),
        ("retry_fallback", true, true, Some("retry_fallback")),
        ("edit_prompt", true, true, Some("edit_prompt")),
        ("cancelled", true, true, Some("cancelled")),
        ("server-model-differs", false, false, None),
    ] {
        if only.as_deref().is_some_and(|selected| selected != label) {
            continue;
        }
        let evidence = measure(label, sdk, aliases, choice).await;
        println!(
            "refusal probe {label}: dialog={}, turns={}",
            evidence["stdout"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["line"]
                    .as_str()
                    .unwrap()
                    .contains("\"dialog_kind\":\"refusal_fallback_prompt\"")),
            evidence["turns"]
        );
        report.push(evidence);
        if let Some(path) = std::env::var_os("THALAMUS_CC_REFUSAL_REPORT") {
            std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
        }
    }
    assert!(!report.is_empty(), "unknown probe case {only:?}");
}
