use super::*;
use crate::runner::Binding;
use cortexkit_role_llm_runner::describe::check_describe;
use subc_protocol::{Flags, Frame, FrameType, Principal, Priority};
use tokio::{io::DuplexStream, sync::mpsc, task::JoinHandle, time::timeout};

const READER: &str = "occipital";
const PROMPT: &str = "ANTIGRAVITY_STREAMED_TOOL: Please echo the streamed text.";
const FINAL_REPLY: &str = "The streamed echo is complete.";
const README: &str =
    include_str!("../../../../test-vectors/thalamus-antigravity-plain-feed-v1.1/README.md");

/// A test peer binds the caller, scope, and session as a daemon would, then reads
/// the actual response bodies, including errors and bare stream frames.
pub(super) struct Route {
    peer: DuplexStream,
    replies: mpsc::Receiver<Frame>,
    serving: JoinHandle<Result<(), crate::Error>>,
}

impl Route {
    const CHANNEL: u16 = 7;
    const EPOCH: u32 = 7;

    pub async fn bind(runner: Arc<Runner>, binding: &Binding) -> Self {
        let (peer, mut module) = tokio::io::duplex(8192);
        let (tx, replies) = mpsc::channel(64);
        let serving = tokio::spawn(async move {
            crate::wire::serve_with_runner(
                &mut module,
                &tx,
                Arc::new(crate::health::Health::default()),
                None,
                Some(runner),
            )
            .await
        });
        let mut route = Self {
            peer,
            replies,
            serving,
        };
        route
            .send(0, 0, 1, &json!({"op":"route.bind","route_channel":Self::CHANNEL,
                "epoch":Self::EPOCH,"target":{"kind":"management_surface","module_id":"thalamus-harness"},
                "identity":binding.identity,"principal":binding.principal,"scope":binding.stamp}))
            .await;
        assert_eq!(route.receive().await.header.ty, FrameType::Response);
        route
    }

    async fn send(&mut self, channel: u16, epoch: u32, corr: u64, body: &Value) {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            corr,
            serde_json::to_vec(body).unwrap(),
        )
        .unwrap();
        subc_transport::write_frame(&mut self.peer, &frame)
            .await
            .unwrap();
    }

    pub async fn request(&mut self, corr: u64, body: &Value) {
        self.send(Self::CHANNEL, Self::EPOCH, corr, body).await;
    }

    pub async fn receive(&mut self) -> Frame {
        timeout(Duration::from_secs(45), self.replies.recv())
            .await
            .expect("the route did not answer")
            .expect("the route closed")
    }

    pub async fn answer(&mut self, corr: u64, request: &Value, ty: FrameType) -> Value {
        self.request(corr, request).await;
        let answer = self.receive().await;
        body(answer, corr, ty)
    }

    pub async fn close(self) {
        drop(self.peer);
        self.serving.await.unwrap().unwrap();
    }
}

pub(super) fn body(frame: Frame, corr: u64, ty: FrameType) -> Value {
    assert_eq!(frame.header.corr, corr);
    let value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, ty, "{value}");
    value
}

pub(super) fn request(method: &str, params: Value) -> Value {
    json!({"method": method, "params": params})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_records_plain_feed() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let mut reader = owner.clone();
    reader.principal = Some(Principal::Reserved {
        module_id: READER.into(),
    });
    let mut route = Route::bind(module.runner.clone(), &reader).await;

    let describe_request = request("role.describe", json!({}));
    let describe = route
        .answer(2, &describe_request, FrameType::Response)
        .await;
    let checked = check_describe(&describe["result"]).unwrap();
    assert!(!checked.declares("block_order"));
    assert!(checked.declares("history_display"));

    let ordered_request = request("session.subscribe", json!({"block_order":true}));
    let refusal = route.answer(3, &ordered_request, FrameType::Error).await;
    assert_eq!(
        refusal,
        json!({"code":"invalid_params",
        "message":"invalid or unsupported parameter block_order","detail":{"field":"block_order"}})
    );

    let plain_request = request("session.subscribe", json!({}));
    route.request(4, &plain_request).await;
    // A successful subscription has no acknowledgement. Wait for it to listen before
    // sending the first prompt so the record starts before any turn or display event.
    let session = reader.session_ref().unwrap();
    listening(&module, &session).await;

    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let run = module
        .start_run_planned(&owner, "plain-feed", PROMPT, planned)
        .await;
    let mut frames = Vec::new();
    let mut read_during_turn = false;
    timeout(Duration::from_secs(45), async {
        loop {
            let frame = body(route.receive().await, 4, FrameType::StreamData);
            let event = &frame["event"];
            if event["type"] == "text_delta" {
                check_stored_replies(&module, &reader, None).await;
            } else if event["type"] == "tool_started" {
                let mid = event["mid"].as_str().expect("the live call's message ID");
                check_stored_replies(&module, &reader, Some(mid)).await;
                read_during_turn =
                    module
                        .runner
                        .admitted_run(&session)
                        .unwrap()
                        .is_some_and(|active| {
                            active.state == "active" && run.as_str() == Some(active.run_id.as_str())
                        });
            }
            let ended = frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == run;
            frames.push(frame);
            if ended {
                break;
            }
        }
    })
    .await
    .expect("the plain feed never reported the run's end");
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    // The stream stays open after the turn. Keep any frames that follow run_finished
    // until the session goes quiet, without adding a synthetic end-of-stream body.
    while let Ok(frame) = timeout(Duration::from_millis(500), route.receive()).await {
        frames.push(body(frame, 4, FrameType::StreamData));
    }

    let history_request = request("session.history", json!({"form":"display"}));
    let history = route.answer(5, &history_request, FrameType::Response).await;
    check_turn(&frames, &history["result"], &run);
    assert!(
        read_during_turn,
        "did not read a stored reply during the run"
    );
    check_planner_tool_parts(&rig);
    route.close().await;
    module.stop().await;

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PLAIN_FEED") {
        // The recorded set also held an OpenCode 2 comparison, which this test no longer
        // makes.
        let readme: String = README
            .split_inclusive('\n')
            .filter(|line| !line.contains("opencode2-role-describe"))
            .collect();
        write_samples(
            Path::new(&dir),
            &readme,
            &[
                ("antigravity-role-describe", &describe_request, describe),
                ("ordered-subscribe", &ordered_request, refusal),
                ("plain-subscribe", &plain_request, Value::Array(frames)),
                ("session-history-display", &history_request, history),
            ],
        );
    }
}

/// Wait until the session has its one subscriber.
pub(super) async fn listening(module: &Module, session: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            if module
                .runner
                .live_events
                .lock()
                .unwrap()
                .get(session)
                .is_some_and(|state| state.subscribers() == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the plain subscription did not open");
}

async fn check_stored_replies(module: &Module, reader: &Binding, expected_mid: Option<&str>) {
    for method in ["session.read", "session.history"] {
        let page = module.call(reader, method, json!({})).await;
        let replies = page["messages"]
            .as_array()
            .unwrap_or_else(|| panic!("expected a raw page from {method}: {page}"))
            .iter()
            .filter(|entry| entry["role"] == "assistant" || entry["message"]["role"] == "model");
        let mut found = expected_mid.is_none();
        for entry in replies {
            // This successful echo turn has no failed or cancelled model steps.
            assert_eq!(
                entry["message"]["status"],
                history::STEP_DONE,
                "{method}: {entry}"
            );
            assert!(entry["message"]["finishedAt"].is_u64(), "{method}: {entry}");
            found |= expected_mid.is_some_and(|mid| entry["mid"] == mid);
        }
        assert!(found, "{method} has no row for {expected_mid:?}: {page}");
    }
}

fn check_turn(frames: &[Value], history: &Value, run: &Value) {
    for (i, frame) in frames.iter().enumerate() {
        assert_eq!(frame["seq"], i + 1, "{frame}");
        assert_ne!(frame["kind"], "block_started", "{frame}");
        assert!(
            !matches!(
                frame["event"]["type"].as_str(),
                Some("block_started" | "display_gap")
            ),
            "{frame}"
        );
        assert!(frame["event"].get("order").is_none(), "{frame}");
    }
    let events = |kind| {
        frames
            .iter()
            .map(|frame| &frame["event"])
            .filter(move |event| event["type"] == kind)
    };
    assert!(
        events("run_started").any(|event| event["run_id"] == *run),
        "{frames:#?}"
    );
    let rows = history["messages"]
        .as_array()
        .expect("a display history page");
    let assistant = || rows.iter().filter(|row| row["row"]["role"] == "assistant");
    for row in assistant() {
        let text: String = events("text_delta")
            .filter(|event| event["mid"] == row["mid"])
            .filter_map(|event| event["delta"].as_str())
            .collect();
        assert_eq!(text.trim(), row["row"]["text"].as_str().unwrap(), "{row}");
    }
    assert!(events("text_delta").all(|event| assistant().any(|row| row["mid"] == event["mid"])));
    let parts: Vec<_> = rows
        .iter()
        .flat_map(|row| row["row"]["parts"].as_array().into_iter().flatten())
        .collect();
    let [prompt, reply, call, result, final_reply] = parts.as_slice() else {
        panic!("expected a prompt, reply, single tool call, result and final reply: {history}");
    };
    assert_eq!(prompt["text"], PROMPT);
    assert_eq!(reply["text"], "I will echo the streamed text.");
    assert_eq!(call["type"], "tool_call");
    assert_eq!(result["type"], "tool_result");
    assert_eq!(result["content"], "ECHO_RECOVERED");
    let id = call["tool_call_id"]
        .as_str()
        .expect("the stored tool call's ID");
    assert_eq!(result["tool_call_id"], id);
    assert_eq!(final_reply["text"], FINAL_REPLY);
    assert!(
        rows.iter().all(|row| row.get("part_orders").is_none()),
        "{history}"
    );

    let mid = &rows
        .iter()
        .find(|row| {
            row["row"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part == *call)
        })
        .expect("a display row for the stored tool call")["mid"];
    let display = |kind| {
        let matches: Vec<_> = frames
            .iter()
            .filter(|frame| frame["event"]["type"] == kind)
            .collect();
        let [frame] = matches.as_slice() else {
            panic!(
                "expected one {kind} frame, got {}: {frames:#?}",
                matches.len()
            );
        };
        assert_eq!(frame["kind"], "control");
        assert_eq!(frame["event"]["mid"], *mid);
        assert_eq!(frame["event"]["tool_call_id"], id);
        *frame
    };
    let started = display("tool_started");
    let finished = display("tool_finished");
    let key = call["call_key"]
        .as_str()
        .expect("the stored tool call's key");
    assert_eq!(started["event"]["call_key"], key);
    assert_eq!(finished["event"]["call_key"], key);
    assert_eq!(call["name"], "echo");
    assert_eq!(started["event"]["name"], call["name"]);
    assert_eq!(started["event"]["arguments"], call["arguments"]);
    assert_eq!(started["event"]["arguments_truncated"], false);
    assert_eq!(finished["event"]["outcome"], "ok");
    assert_eq!(
        finished["event"]["output_bytes"],
        result["content"].as_str().unwrap().len()
    );
    let ended = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == *run)
        .unwrap();
    let seq = |frame: &Value| frame["seq"].as_u64().unwrap();
    assert!(seq(started) < seq(finished) && seq(finished) < seq(ended));
}

fn check_planner_tool_parts(rig: &Rig) {
    let requests = planners_from(rig, 0);
    let last = requests.last().expect("a planner request after the tool");
    let parts: Vec<_> = last["contents"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .filter(|part| part.get("functionCall").is_some() || part.get("functionResponse").is_some())
        .cloned()
        .collect();
    // The plan name is for readers only. Replay must keep the original MCP
    // call and result names, arguments, result content and thought signature.
    assert_eq!(
        parts,
        [
            json!({"functionCall":{"name":"mcp_thalamus_echo",
                "args":{"text":"streamed text","toolSummary":"Echo text"}},
                "thoughtSignature":"YWd5U2lnRWNobw=="}),
            json!({"functionResponse":{"name":"mcp_thalamus_echo",
                "response":{"output":"ECHO_RECOVERED"}}}),
        ]
    );
}

/// Write `samples` as request and reply files with `readme` and their checksums.
pub(super) fn write_samples(dir: &Path, readme: &str, samples: &[(&str, &Value, Value)]) {
    let hostname = if cfg!(windows) {
        std::env::var("COMPUTERNAME").unwrap()
    } else {
        std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap()
    };
    let hostname = hostname.trim().to_ascii_lowercase();
    assert!(!hostname.is_empty(), "the recording host has no name");
    std::fs::create_dir(dir).unwrap();
    let mut sums = String::new();
    let mut write = |name: &str, text: &str| {
        assert!(
            crate::runner::tests::private(text).is_none(),
            "personal data in {name}"
        );
        assert!(
            !text.to_ascii_lowercase().contains(&hostname),
            "recording host name in {name}"
        );
        std::fs::write(dir.join(name), text).unwrap();
        use std::fmt::Write as _;
        writeln!(sums, "{:x}  {name}", Sha256::digest(text.as_bytes())).unwrap();
    };
    for (stem, request, reply) in samples {
        for (suffix, body) in [("request", *request), ("reply", reply)] {
            let text = serde_json::to_string_pretty(body).unwrap() + "\n";
            write(&format!("{stem}.{suffix}.json"), &text);
        }
    }
    write("README.md", readme);
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

/// An automatic message, sent as Code Tools sends a finished command, starts a turn on an
/// idle session. The readers see that it is one, and not the person's words, while the
/// agent got only its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_an_automatic_message_as_a_notice() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_FIRST", plan())
        .await;
    settle(&module.runner, &binding, &run, 45).await;
    let from = rig.requests().len();
    let text = "[BACKGROUND BASH COMPLETED] synthetic-task (exit 0)";
    let run = module
        .start_run_with(
            &binding,
            json!({"send_id": "aft:bash:synthetic-task", "prompt": text, "notice": true,
                "delivery": ["tool_result", "steer", "idle_start"],
                "dedupe_key": "aft:bash:synthetic-task",
                "expires_at_ms": crate::now().0 + 600_000}),
        )
        .await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        status["usage"]["output_tokens"].as_u64() > Some(0),
        "{status}"
    );
    let sent = planners_from(&rig, from);
    assert!(sent[0]["contents"].to_string().contains("synthetic-task"));
    assert!(
        !sent[0]["contents"].to_string().contains("notice"),
        "{sent:?}"
    );

    let page = module
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 20, "include_display_facts": true}),
        )
        .await;
    let rows = page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let prompts: Vec<(bool, bool)> = rows
        .iter()
        .filter(|row| row["message"]["kind"] == "prompt")
        .map(|row| {
            (
                row.to_string().contains("synthetic-task"),
                row["notice"] == true,
            )
        })
        .collect();
    assert_eq!(prompts, [(false, false), (true, true)], "{page}");
    let head = module.call(&binding, "session.head", json!({})).await;
    assert!(head["usage"]["output_tokens"].as_u64() > Some(0), "{head}");
    module.stop().await;
}
