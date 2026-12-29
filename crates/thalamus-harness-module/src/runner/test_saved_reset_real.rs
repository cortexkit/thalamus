//! A ChatGPT account that meets its five-hour limit in the middle of a turn, on a real
//! host with the real ChatGPT sign-in plugin: what the OpenCode 2 and Pi tests share.
//!
//! ChatGPT is a loopback stand-in (`test_saved_reset_real/chatgpt.py`). Routing is the
//! stand-in [`Fake`] behind the module's own relay: it names the account at the start of
//! the turn, then says twice to wait while a saved reset is used, and then offers the same
//! account ([`Chat::whose_reset_opens_the_account`]), or it refuses at once
//! ([`Chat::whose_accounts_are_all_at_their_limit`]). The host, its Thalamus plugin, the
//! sign-in plugin, the vault relay and the module between them are real.
//!
//! With `THALAMUS_SAVED_RESET_EVIDENCE_DIR` set (a folder relative to the repository
//! root), [`Chat::keep_evidence`] writes there what the sign-in plugin logged, what it asked
//! and was answered, and what routing was asked and answered.

use crate::routing::tests::{AccountAnswer, Fake};
use crate::vault_relay::stand_in::{StandIn, ACCOUNT};
use serde_json::{json, value::RawValue, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) const CREDENTIAL: &str = "chatgpt:openai";
pub(crate) const PROMPT: &str = "Is the build green?";
/// The whole reply of the request that goes on after the wait.
const ANSWER: &str = "The build is green: 128 tests passed, none failed.";
/// How far ahead routing sets the time to ask again while a reset is being used.
const ASK_AGAIN_MS: u64 = 5_000;

/// Loaded into the host before the sign-in plugin: keeps `fetch` on loopback, and writes
/// every account question of a plugin and its answer to the file `PI_TEST_QUESTIONS` names,
/// passing both on unchanged.
pub(crate) const PRELUDE: &str = concat!(
    include_str!("../pi_hosted/tests/real/sign_in_plugins/loopback-fetch.mjs"),
    r#"
const ACCESSOR = Symbol.for("cortexkit.routing");
let installed = globalThis[ACCESSOR];
const note = (row) => appendFileSync(process.env.PI_TEST_QUESTIONS, `${JSON.stringify({ at_ms: Date.now(), ...row })}\n`);
const noted = (sessionId) => {
  const handle = installed(sessionId);
  if (!handle) return handle;
  return {
    ...handle,
    async accountFor(request, options) {
      note({ question: request });
      const answer = await handle.accountFor(request, options);
      note({ answer });
      return answer;
    },
    report(report) {
      note({ report });
      return handle.report(report);
    },
  };
};
Object.defineProperty(globalThis, ACCESSOR, {
  configurable: true,
  get: () => installed && noted,
  set: (accessor) => { installed = accessor; },
});
"#
);

/// A model request as the stand-in for ChatGPT received it.
#[derive(serde::Deserialize, Debug)]
struct Request {
    at_ms: u64,
    transport: String,
    connection: u64,
    path: String,
    authorization: Option<String>,
    account: Option<String>,
    outcome: String,
    text: String,
    /// What ChatGPT answered, as the items of the response's output.
    output: Vec<Value>,
}

/// One item of a request's input.
#[derive(Debug)]
enum Item {
    /// The item's exact text, from a request.
    Sent(String),
    /// ChatGPT's own output, which it keeps when a request goes on from a response.
    Kept(Value),
}

impl Request {
    /// The request's members, each with its exact text.
    fn members(&self) -> BTreeMap<String, Box<RawValue>> {
        serde_json::from_str(&self.text).unwrap()
    }

    /// The whole input ChatGPT reads for the request. Over a WebSocket a host may send
    /// only what is new since the response it names; the rest comes from that response's
    /// request and its output.
    fn input(&self, received: &[Request]) -> Vec<Item> {
        let mut members = self.members();
        let own: Vec<Box<RawValue>> = serde_json::from_str(members["input"].get()).unwrap();
        let own = own.iter().map(|item| Item::Sent(item.get().to_owned()));
        let Some(previous) = members.remove("previous_response_id") else {
            return own.collect();
        };
        let id: String = serde_json::from_str(previous.get()).unwrap();
        let number: usize = id.strip_prefix("resp_").unwrap().parse().unwrap();
        let previous = &received[number - 1];
        previous
            .input(received)
            .into_iter()
            .chain(previous.output.iter().cloned().map(Item::Kept))
            .chain(own)
            .collect()
    }
}

/// ChatGPT's prompt cache serves a request as far as its prompt equals an earlier one. The
/// two requests give the model the same text: the same input, item by item and byte for
/// byte, and every other member but the ones that name the request. An item that ChatGPT
/// wrote and the host sends back is compared by its values, since ChatGPT keeps no text of
/// it that the test could see.
fn assert_same_prompt(before: &Request, after: &Request, received: &[Request]) {
    let (sent, again) = (before.input(received), after.input(received));
    assert_eq!(sent.len(), again.len(), "{sent:?}\n{again:?}");
    for pair in sent.iter().zip(&again) {
        let equal = match pair {
            (Item::Sent(one), Item::Sent(other)) => one == other,
            (Item::Kept(one), Item::Kept(other)) => one == other,
            (Item::Kept(kept), Item::Sent(text)) | (Item::Sent(text), Item::Kept(kept)) => {
                serde_json::from_str::<Value>(text).unwrap() == *kept
            }
        };
        assert!(equal, "the input changed over the wait: {pair:?}");
    }
    let others = |request: &Request| -> BTreeMap<String, String> {
        request
            .members()
            .into_iter()
            .filter(|(name, _)| {
                !["input", "previous_response_id", "client_metadata"].contains(&name.as_str())
            })
            .map(|(name, text)| (name, text.get().to_owned()))
            .collect()
    };
    let (one, other) = (others(before), others(after));
    assert!(one.contains_key("prompt_cache_key"), "{one:?}");
    assert_eq!(one, other, "the request changed over the wait");
}

/// What the runner said of the turn's run.
pub(crate) struct Turn {
    /// Each status that differs from the one before it, and when it was read.
    pub statuses: Vec<(u64, Value)>,
    /// The session's display rows from the prompt on.
    pub rows: Vec<Value>,
}

impl Turn {
    /// Reads `status` until the run has ended.
    pub(crate) async fn follow(status: impl AsyncFn() -> Value) -> Vec<(u64, Value)> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        let mut statuses: Vec<(u64, Value)> = Vec::new();
        loop {
            let now = status().await;
            if statuses.last().is_none_or(|(_, last)| *last != now) {
                statuses.push((crate::now().0, now.clone()));
            }
            if !matches!(now["state"].as_str(), Some("pending" | "active" | "paused")) {
                return statuses;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the run never ended: {statuses:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The rows of `history` (`session.history` in its display form) from the prompt on.
    pub(crate) fn rows(history: &Value) -> Vec<Value> {
        history["messages"]
            .as_array()
            .unwrap_or_else(|| panic!("not a display page: {history}"))
            .iter()
            .map(|entry| entry["row"].clone())
            .skip_while(|row| !row.to_string().contains(PROMPT))
            .collect()
    }

    fn end(&self) -> &Value {
        &self.statuses.last().unwrap().1
    }

    fn waits(&self) -> Vec<&Value> {
        self.statuses
            .iter()
            .map(|(_, status)| status)
            .filter(|status| status["state"] == "paused" || status.get("awaits").is_some())
            .collect()
    }
}

/// One turn's ChatGPT and routing.
pub(crate) struct Chat {
    server: std::process::Child,
    pub port: u16,
    pub routing: Arc<Fake>,
    folder: PathBuf,
    /// When ChatGPT says the account's limit resets, in seconds.
    resets_at: u64,
    /// Every answer routing gave, and when.
    answers: Arc<Mutex<Vec<(u64, Value)>>>,
}

impl Drop for Chat {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

fn curl(args: &[&str]) -> Vec<u8> {
    let output = std::process::Command::new("curl")
        .args(["-fsS"])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    output.stdout
}

/// ChatGPT's refusal of a WebSocket request at the usage limit, as recorded, with the
/// times and windows of an account at its five-hour limit.
fn usage_limit(resets_at: u64) -> Value {
    let recorded: Value = serde_json::from_str(include_str!(
        "../../../thalamus-harness-runner/src/runner/test-fixtures/opencode2-chatgpt-usage-limit-error.json"
    ))
    .unwrap();
    let mut frame: Value =
        serde_json::from_str(recorded["response"]["body"].as_str().unwrap()).unwrap();
    let left = resets_at - crate::now().0 / 1000;
    let error = &mut frame["error"];
    assert_eq!(error["type"], "usage_limit_reached");
    for (member, value) in [
        ("resets_at", resets_at),
        ("resets_in_seconds", left),
        ("limit_window_minutes", 300),
    ] {
        assert!(error[member].is_u64(), "the recording has no {member}");
        error[member] = json!(value);
    }
    let weekly = resets_at + 400_000;
    for (header, value) in [
        ("X-Codex-Primary-Window-Minutes", 300),
        ("X-Codex-Primary-Reset-After-Seconds", left),
        ("X-Codex-Primary-Reset-At", resets_at),
        ("X-Codex-Secondary-Used-Percent", 40),
        ("X-Codex-Secondary-Window-Minutes", 10_080),
        ("X-Codex-Secondary-Reset-After-Seconds", left + 400_000),
        ("X-Codex-Secondary-Reset-At", weekly),
    ] {
        assert!(
            frame["headers"][header].is_string(),
            "the recording has no {header}"
        );
        frame["headers"][header] = json!(value.to_string());
    }
    json!({"frame": frame.to_string(), "headers": frame["headers"]})
}

impl Chat {
    /// Keep a single account and vary only the speed chosen by routing.
    pub(crate) fn for_priority(folder: &Path) -> Self {
        let chat = Self::start(folder);
        *chat.routing.capabilities.lock().unwrap() = Some(["service_tier".to_owned()].into());
        for fast in [true, true, false, false, false, true, true, true] {
            chat.will_answer(move || {
                let mut answer = json!({"account": {"account_id": ACCOUNT, "credential_id": CREDENTIAL, "method":"chatgpt", "provider":"openai"}});
                if fast {
                    answer["service_tier_chosen"] = json!("fast");
                }
                Ok(answer)
            });
        }
        chat
    }

    /// Use the real sign-in plugin and inspect the requests received by the
    /// provider, not the picker or the plugin's account answers. A returned
    /// view must already be in the first request with the changed priority.
    pub(crate) async fn check_priority(
        &self,
        runner: &crate::runner::Runner,
        binding: &crate::runner::Binding,
        mc: &crate::runner::test_providers::Mc,
        model: &str,
        plan: Value,
        adopted: bool,
    ) {
        use cortexkit_role_compaction::read::Role;
        use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
        let call = async |method: &str, params: Value| {
            let body = json!({"method":method,"params":params}).to_string();
            let reply = Box::pin(runner.dispatch(binding, body.as_bytes())).await?;
            Ok::<Value, crate::runner::Refusal>(serde_json::from_str(&reply).unwrap())
        };
        runner.set_service_tier_for_test(true);
        runner.set_mid_run_model(true);
        for (i, (tier, fast, rides)) in [
            ("standard", false, 0),
            ("fast", true, 1),
            ("fast", true, 1),
            ("standard", false, 2),
            ("fast", false, 2),
        ]
        .into_iter()
        .enumerate()
        {
            let next = match i {
                1 => Some(1),
                3 => Some(2),
                _ => None,
            };
            *mc.ride_view.lock().unwrap() = next.map(|v| {
                let insert = EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec![format!("VIEW_ON_PRIORITY_{v}")],
                    ),
                };
                json!(View::seal(v, vec![Edit::new(v, insert)]))
            });
            let prompt = format!("PRIORITY_PROBE_{i}");
            let mut send = json!({"prompt":prompt,"send_id":format!("priority-{i}"),
                "model":{"provider":"openai","model":model},"service_tier":tier});
            if !adopted && i == 0 {
                send["plan"] = plan.clone();
            }
            let until = tokio::time::Instant::now() + Duration::from_secs(60);
            let run = loop {
                let answer = call("session.send", send.clone()).await;
                match &answer {
                    Ok(sent) if sent["run_id"].is_string() => break sent["run_id"].clone(),
                    Err(error) if error.code != "transient" => panic!("{error:?}"),
                    _ => assert!(tokio::time::Instant::now() < until, "{answer:?}"),
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            };
            let statuses =
                Turn::follow(async || call("run.status", json!({"run_id":run})).await.unwrap())
                    .await;
            assert_eq!(
                statuses.last().unwrap().1["state"],
                "completed",
                "{statuses:?}"
            );
            let captures = self.requests();
            let main: Vec<_> = captures.iter().filter(|r| r.outcome != "side").collect();
            assert_eq!(main.len(), i + 1, "unexpected number of provider requests");
            let body: Value = serde_json::from_str(&main[i].text).unwrap();
            assert!(main[i].text.contains(&prompt));
            assert_eq!(
                body["service_tier"].as_str(),
                fast.then_some("priority"),
                "request {i}"
            );
            let calls = mc.calls_to("compaction.ride");
            assert_eq!(calls.len(), rides, "request {i}: {calls:?}");
            if let Some(v) = next {
                let params = &calls.last().unwrap()["params"];
                assert_eq!(params["causes"], json!(["tier_change"]));
                assert_eq!(
                    params["conditions"]["model"].get("service_tier"),
                    fast.then_some(&json!("priority"))
                );
                assert_eq!(
                    main[i]
                        .text
                        .matches(&format!("VIEW_ON_PRIORITY_{v}"))
                        .count(),
                    1,
                    "request {i}, expected view {v}; ride {params}"
                );
                eprintln!("PRIORITY_RIDE {i} {params}");
            }
        }
        // Hold the answer until a Fast selection is ready. The tool result
        // then starts the first Fast request, and the next turn stays Fast.
        let standard = json!({"provider":"openai", "model":model});
        let fast = json!({"provider":"openai", "model":model, "service_tier":"fast"});
        let refresh = |generation: u64, selection: &Value| {
            let mut plan = plan.clone();
            plan["model"] = selection.clone();
            json!({"generation":generation, "policy":"on_history_rebuild", "plan":plan})
        };
        call("session.refresh", refresh(1, &standard))
            .await
            .unwrap();
        let send = async |id: &str| {
            let params = json!({"send_id":id,"prompt":id});
            let until = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                let sent = call("session.send", params.clone()).await.unwrap();
                if sent["run_id"].is_string() {
                    break sent["run_id"].clone();
                }
                assert!(tokio::time::Instant::now() < until, "{sent}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let run = send("PRIORITY_PROBE_MID").await;
        let until = tokio::time::Instant::now() + Duration::from_secs(60);
        while !self.requests().iter().any(|r| r.outcome == "tool_call") {
            assert!(
                tokio::time::Instant::now() < until,
                "the held request never arrived"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let costs = call("session.model_change_costs", json!({"model":fast}))
            .await
            .unwrap();
        assert_eq!(costs["ask"], true, "{costs}");
        let mut pick = refresh(2, &fast);
        pick["model_from"] = json!("next_step");
        pick["model_basis"] = costs["basis"].clone();
        call("session.refresh", pick).await.unwrap();
        let reference = binding.session_ref().unwrap();
        while !runner
            .run_models(&reference)
            .unwrap()
            .is_some_and(|m| m.offered.is_some())
        {
            assert!(tokio::time::Instant::now() < until, "no Fast offer");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let marker = InsertedMessage::new("head", Role::User, vec!["VIEW_ON_PRIORITY_MID".into()]);
        *mc.ride_view.lock().unwrap() = Some(json!(View::seal(
            3,
            vec![Edit::new(
                3,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: marker
                }
            )]
        )));
        curl(&[
            "-X",
            "POST",
            &format!("http://127.0.0.1:{}/release-tool", self.port),
        ]);
        let completed = async |id: Value| {
            let statuses =
                Turn::follow(async || call("run.status", json!({"run_id":id})).await.unwrap())
                    .await;
            assert_eq!(
                statuses.last().unwrap().1["state"],
                "completed",
                "{statuses:?}"
            );
        };
        completed(run).await;
        *mc.ride_view.lock().unwrap() = None;
        completed(send("PRIORITY_PROBE_NEXT").await).await;
        let captures = self.requests();
        let main: Vec<_> = captures.iter().filter(|r| r.outcome != "side").collect();
        for (i, request) in main.iter().enumerate() {
            let body: Value = serde_json::from_str(&request.text).unwrap();
            eprintln!(
                "wire {i} {} {} {} {}",
                request.at_ms, request.transport, request.connection, body["service_tier"]
            );
        }
        for (i, ask) in self.routing.account_requests().iter().enumerate() {
            eprintln!(
                "ask {i} {} {} {}",
                ask["model"], ask["mode"], ask["service_tier"]
            );
        }
        eprintln!(
            "replies {:?}",
            self.answers
                .lock()
                .unwrap()
                .iter()
                .map(|(at, v)| (*at, &v["service_tier_chosen"]))
                .collect::<Vec<_>>()
        );
        eprintln!(
            "questions {:?}",
            self.plugin_rows("question")
                .iter()
                .map(|q| (&q["modelId"], &q["step"]))
                .collect::<Vec<_>>()
        );
        for (request, speed) in
            main[5..]
                .iter()
                .zip([None, Some("priority"), Some("priority"), Some("priority")])
        {
            let body: Value = serde_json::from_str(&request.text).unwrap();
            assert_eq!(body["service_tier"].as_str(), speed);
        }
        assert_eq!(main.len(), 9);
        assert_eq!(main[6].text.matches("VIEW_ON_PRIORITY_MID").count(), 1);
        if !adopted {
            // OpenCode's plugin keeps the account for the turn: it asks once per turn, once
            // more when the speed changes, and not at the step that changes nothing. It
            // opens a new connection when the speed changes, and only then.
            let questions = self.plugin_rows("question");
            assert_eq!(questions.len(), 8, "{questions:?}");
            for question in &questions {
                assert_eq!(question["step"], "main", "{question}");
            }
            assert_ne!(main[6].connection, main[5].connection);
            for request in &main[7..] {
                assert_eq!(request.connection, main[6].connection, "a new connection");
            }
        }
        let calls = mc.calls_to("compaction.ride");
        assert_eq!(calls.len(), 3, "{calls:?}");
        let params = &calls[2]["params"];
        assert_eq!(params["causes"], json!(["tier_change"]));
        eprintln!("PRIORITY_RIDE mid {params}");
    }

    /// Every question gets the same account.
    pub(crate) fn for_models(folder: &Path) -> Self {
        let chat = Self::start(folder);
        for _ in 0..6 {
            chat.will_answer(|| {
                Ok(
                    json!({"account": {"account_id": ACCOUNT, "credential_id": CREDENTIAL,
                    "method": "chatgpt", "provider": "openai"}}),
                )
            });
        }
        chat
    }

    /// Another model picked while the turn's first answer is under way: the plugin asks for
    /// an account with the new model before its first request, and again with the earlier
    /// one when ChatGPT refuses the new model.
    pub(crate) async fn check_model_change(
        &self,
        runner: &crate::runner::Runner,
        binding: &crate::runner::Binding,
        (first, other): (&str, &str),
        plan: Value,
        refuses: bool,
    ) {
        let call = async |method: &str, params: Value| {
            let body = json!({"method":method,"params":params}).to_string();
            let reply = Box::pin(runner.dispatch(binding, body.as_bytes())).await?;
            Ok::<Value, crate::runner::Refusal>(serde_json::from_str(&reply).unwrap())
        };
        let post = |path: &str| {
            curl(&[
                "-X",
                "POST",
                &format!("http://127.0.0.1:{}{path}", self.port),
            ]);
        };
        runner.set_mid_run_model(true);
        if refuses {
            post("/refuse-other");
        }
        let on = |model: &str| {
            let mut plan = plan.clone();
            plan["model"] = json!({"provider": "openai", "model": model});
            plan
        };
        let send = json!({"send_id": "models", "prompt": "PRIORITY_PROBE_MID", "plan": on(first)});
        let until = tokio::time::Instant::now() + Duration::from_secs(90);
        let run = loop {
            let answer = call("session.send", send.clone()).await;
            match &answer {
                Ok(sent) if sent["run_id"].is_string() => break sent["run_id"].clone(),
                Err(error) if error.code != "transient" => panic!("{error:?}"),
                _ => assert!(tokio::time::Instant::now() < until, "{answer:?}"),
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        while !self.requests().iter().any(|r| r.outcome == "tool_call") {
            assert!(
                tokio::time::Instant::now() < until,
                "the first request never arrived"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let next = json!({"provider": "openai", "model": other});
        let costs = call("session.model_change_costs", json!({"model": next}))
            .await
            .unwrap();
        call(
            "session.refresh",
            json!({"generation": 1, "plan": on(other), "policy": "on_history_rebuild",
                "model_from": "next_step", "model_basis": costs["basis"]}),
        )
        .await
        .unwrap();
        let reference = binding.session_ref().unwrap();
        while !runner
            .run_models(&reference)
            .unwrap()
            .is_some_and(|models| models.offered.is_some())
        {
            assert!(tokio::time::Instant::now() < until, "no offer: {costs}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        post("/release-tool");
        let statuses =
            Turn::follow(async || call("run.status", json!({"run_id": run})).await.unwrap()).await;
        let received = self.requests();
        let main: Vec<_> = received.iter().filter(|r| r.outcome != "side").collect();
        for request in &main {
            let model = serde_json::from_str::<Value>(&request.text).unwrap()["model"].clone();
            eprintln!(
                "wire {model} {} connection {}",
                request.outcome, request.connection
            );
        }
        let questions = self.plugin_rows("question");
        for question in &questions {
            eprintln!("question {question}");
        }
        assert_eq!(
            statuses.last().unwrap().1["state"],
            "completed",
            "{statuses:?}"
        );
        let sent: Vec<Value> = main
            .iter()
            .map(|r| serde_json::from_str::<Value>(&r.text).unwrap()["model"].clone())
            .collect();
        let asked: Vec<&Value> = questions
            .iter()
            .map(|question| &question["modelId"])
            .collect();
        if refuses {
            assert_eq!(sent, [first, other, first, first]);
            assert_eq!(asked, [first, other, first]);
        } else {
            assert_eq!(sent, [first, other, other]);
            assert_eq!(asked, [first, other]);
        }
        for question in &questions {
            assert_eq!(question["step"], "main", "{question}");
        }
    }

    /// `folder` is empty and the test's own.
    fn start(folder: &Path) -> Self {
        std::fs::create_dir_all(folder).unwrap();
        let resets_at = crate::now().0 / 1000 + 7_200;
        let (script, refusal) = (folder.join("chatgpt.py"), folder.join("usage-limit.json"));
        std::fs::write(&script, include_str!("test_saved_reset_real/chatgpt.py")).unwrap();
        std::fs::write(&refusal, usage_limit(resets_at).to_string()).unwrap();
        let mut server = std::process::Command::new("python3")
            .args([&script, &refusal])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut port = String::new();
        std::io::BufReader::new(server.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        let routing = Fake::new();
        *routing.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
        // A question the script has no answer for.
        *routing.answer.lock().unwrap() = Err(json!({"code": "asked_once_too_often"}));
        let chat = Self {
            server,
            port: port.trim().parse().unwrap(),
            routing,
            folder: folder.to_owned(),
            resets_at,
            answers: Arc::default(),
        };
        chat.will_answer(|| {
            Ok(
                json!({"account": {"account_id": ACCOUNT, "credential_id": CREDENTIAL},
                "reason": {"decision_id": "before-the-limit"}}),
            )
        });
        chat
    }

    /// Routing answers the questions after the limit with two waits for a saved reset, and
    /// then with the same account, which works again from that moment.
    pub(crate) fn whose_reset_opens_the_account(folder: &Path) -> Self {
        let chat = Self::start(folder);
        for _ in 0..2 {
            chat.will_answer(|| {
                let recorded: Value = serde_json::from_str(include_str!(
                    "../../test-vectors/striatum-route-saved-reset-wait-v1/account-continue.reply.json"
                ))
                .unwrap();
                let mut hold = recorded["result"].clone();
                hold["until_ms"] = json!(crate::now().0 + ASK_AGAIN_MS);
                Ok(hold)
            });
        }
        let reset = format!("http://127.0.0.1:{}/reset", chat.port);
        chat.will_answer(move || {
            curl(&["-X", "POST", &reset]);
            Ok(
                json!({"kind": "offer", "account": ACCOUNT, "credential_id": CREDENTIAL,
                "decision_id": "after-the-reset", "valid_until_ms": crate::now().0 + 60_000}),
            )
        });
        chat
    }

    /// Routing answers the question after the limit with its refusal.
    pub(crate) fn whose_accounts_are_all_at_their_limit(folder: &Path) -> Self {
        let chat = Self::start(folder);
        chat.will_answer(|| {
            Ok(
                json!({"kind": "refuse", "routing_code": "account_pool_exhausted",
                "detail": {"retry_after_s": 7_200}}),
            )
        });
        chat
    }

    fn will_answer(&self, answer: impl FnOnce() -> Result<Value, Value> + Send + 'static) {
        let answers = self.answers.clone();
        let kept: AccountAnswer = Box::new(move || {
            let answer = answer();
            let (Ok(body) | Err(body)) = &answer;
            answers.lock().unwrap().push((crate::now().0, body.clone()));
            answer
        });
        self.routing.account_script.lock().unwrap().push_back(kept);
    }

    /// What the host needs in its environment for [`PRELUDE`] and the sign-in plugin.
    pub(crate) fn environment(&self) -> [(String, String); 4] {
        let origin = format!("http://127.0.0.1:{}", self.port);
        [
            ("PI_TEST_FETCH_LOG", self.path("fetch.log")),
            ("PI_TEST_QUESTIONS", self.path("questions.jsonl")),
            (
                "CORTEXKIT_OPENAI_AUTH_CODEX_ENDPOINT",
                format!("{origin}/codex/responses"),
            ),
            ("PI_TEST_UPSTREAM", origin),
        ]
        .map(|(name, value)| (name.to_owned(), value))
    }

    fn path(&self, name: &str) -> String {
        self.folder.join(name).display().to_string()
    }

    /// Gives the vault the account that routing names.
    pub(crate) fn sign_in(vault: &StandIn) {
        vault.serve_account(CREDENTIAL, &StandIn::chatgpt_token());
        vault.refresh_usage();
    }

    /// What [`PRELUDE`] wrote down of one kind, in order: each `question` the plugin asked,
    /// or each `answer` it got.
    fn plugin_rows(&self, member: &str) -> Vec<Value> {
        std::fs::read_to_string(self.path("questions.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter_map(|mut row| row.get_mut(member).map(Value::take))
            .collect()
    }

    fn requests(&self) -> Vec<Request> {
        let listed = curl(&[&format!("http://127.0.0.1:{}/", self.port)]);
        let mut listed: Value = serde_json::from_slice(&listed).unwrap();
        serde_json::from_value(listed["captures"].take()).unwrap()
    }

    /// The bodies of the calls of `method` that routing received.
    fn told_routing(&self, method: &str) -> Vec<Value> {
        self.routing
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, name, _)| name == method)
            .map(|(_, _, body)| body.clone())
            .collect()
    }

    /// Writes the turn's evidence to `<folder>/<name>/` when a folder is named:
    /// `plugin_log` is the sign-in plugin's own log. Refuses text that holds the account's
    /// token or anything that looks like a secret.
    pub(crate) fn keep_evidence(&self, name: &str, plugin_log: &Path, turn: &Turn) {
        let lines =
            |rows: Vec<Value>| -> String { rows.iter().map(|row| format!("{row}\n")).collect() };
        let log = std::fs::read_to_string(plugin_log).unwrap_or_default();
        let answers = self.answers.lock().unwrap().clone();
        let routed = self
            .routing
            .account_requests()
            .into_iter()
            .zip(answers)
            .flat_map(|(question, (at_ms, answer))| {
                [
                    json!({"question": question}),
                    json!({"at_ms": at_ms, "answer": answer}),
                ]
            })
            .chain(
                self.told_routing("route.account_observe")
                    .into_iter()
                    .map(|told| json!({"observation": told})),
            )
            .collect();
        let requests = self
            .requests()
            .iter()
            .map(|request| {
                json!({"at_ms": request.at_ms, "transport": request.transport,
                    "connection": request.connection, "path": request.path,
                    "outcome": request.outcome, "text": request.text})
            })
            .collect();
        let statuses = turn
            .statuses
            .iter()
            .map(|(at_ms, status)| json!({"at_ms": at_ms, "status": status}))
            .collect();
        let questions = std::fs::read_to_string(self.path("questions.jsonl")).unwrap_or_default();
        let fetches = std::fs::read_to_string(self.path("fetch.log")).unwrap_or_default();
        let files = [
            (plugin_log.file_name().unwrap().to_str().unwrap(), log),
            ("plugin-questions-and-answers.jsonl", questions),
            ("routing-questions-and-answers.jsonl", lines(routed)),
            ("chatgpt-requests.jsonl", lines(requests)),
            ("run-statuses.jsonl", lines(statuses)),
            ("fetches.log", fetches),
        ];
        let folder = std::env::var_os("THALAMUS_SAVED_RESET_EVIDENCE_DIR").map(|folder| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(folder)
                .join(name)
        });
        for (file, text) in files {
            for private in [
                StandIn::chatgpt_token().as_str(),
                "Bearer ",
                "refresh_token",
                "/Users/",
            ] {
                assert!(!text.contains(private), "{file} holds {private}");
            }
            match &folder {
                Some(folder) => {
                    std::fs::create_dir_all(folder).unwrap();
                    std::fs::write(folder.join(file), text).unwrap();
                }
                None => eprintln!("== {name}/{file}\n{text}"),
            }
        }
    }

    /// Every request ChatGPT received. They must have exactly these outcomes, and all go
    /// out on the one account and over `transport`.
    fn turns_requests(&self, transport: &str, outcomes: &[&str]) -> Vec<Request> {
        let requests = self.requests();
        let seen: Vec<&str> = requests
            .iter()
            .map(|request| request.outcome.as_str())
            .collect();
        assert_eq!(seen, outcomes, "ChatGPT received other requests");
        let token = format!("Bearer {}", StandIn::chatgpt_token());
        for request in &requests {
            assert_eq!(request.transport, transport);
            assert_eq!(request.path, "/codex/responses");
            assert_eq!(request.authorization.as_ref(), Some(&token));
            assert_eq!(request.account.as_deref(), Some(ACCOUNT));
        }
        requests
    }

    /// The questions after the limit continue the turn: each names the question of the
    /// refused request and carries the plugin's proof of the limit, to the module and to
    /// routing. Before the limit, OpenCode 2's plugin asks once a turn and Pi's before each
    /// request. Routing sees only the first of those: the module answers the next one itself,
    /// with the account that routing named for this run.
    fn check_questions(&self, refused: &Request, continued: usize) {
        let questions = self.plugin_rows("question");
        let first = questions
            .iter()
            .position(|question| question["mode"] == "continue")
            .unwrap_or_else(|| panic!("the plugin never continued: {questions:?}"));
        assert_eq!(questions.len(), first + continued, "{questions:?}");
        let (before, after) = questions.split_at(first);
        assert!(!before.is_empty() && before.len() <= 2, "{questions:?}");
        for question in &questions {
            assert_eq!(question["waits_for_capacity"], true, "{question}");
        }
        let limited = &before[before.len() - 1]["request_id"];
        assert!(limited.is_string(), "{questions:?}");
        for question in after {
            assert_eq!(question["mode"], "continue", "{question}");
            assert_eq!(question["after"], *limited, "{question}");
            assert_ne!(question["request_id"], *limited, "{question}");
            let proof = &question["exhausted"];
            assert_eq!(proof["account"], ACCOUNT, "{question}");
            assert_eq!(proof["credential_id"], CREDENTIAL, "{question}");
            assert_eq!(proof["limit_window"], "five_hour", "{question}");
            assert_eq!(proof["resets_at_ms"], self.resets_at * 1000, "{question}");
            assert!(
                proof["observed_at_ms"].as_u64() >= Some(refused.at_ms),
                "{question}"
            );
        }

        let asked = self.routing.account_requests();
        assert_eq!(asked.len(), 1 + continued, "{asked:?}");
        let mut selections = BTreeSet::new();
        for ask in &asked[1..] {
            assert_eq!(ask["mode"], "continue", "{ask}");
            assert_eq!(ask["admission_id"], asked[0]["admission_id"], "{ask}");
            assert_eq!(ask["previous_decision_id"], "before-the-limit", "{ask}");
            let mut proof = after[0]["exhausted"].clone();
            proof.as_object_mut().unwrap().remove("started_at_ms");
            assert_eq!(ask["exhausted"], proof, "{ask}");
            assert!(selections.insert(ask["selection_id"].to_string()), "{ask}");
        }
        let limits = self
            .told_routing("route.account_observe")
            .iter()
            .filter(|told| told["kind"] == "account_limit_exhausted")
            .count();
        assert_eq!(limits, 1, "routing heard of the limit once");
    }

    /// The turn waited for the reset and went on by itself, and nothing was sent twice.
    pub(crate) fn check_the_turn_went_on(&self, turn: &Turn, transport: &str) {
        let end = turn.end();
        assert_eq!(end["state"], "completed", "{end}");
        assert!(end.get("error").is_none(), "{end}");
        assert!(end.get("awaits").is_none(), "{end}");
        turn.check_one_turn(1);

        let requests = self.turns_requests(transport, &["tool_call", "refused", "answered"]);
        let [_, refused, answered] = &requests[..] else {
            unreachable!()
        };
        self.check_questions(refused, 3);
        let answers = self.answers.lock().unwrap().clone();
        let holds: Vec<u64> = answers[1..3]
            .iter()
            .map(|(_, hold)| hold["until_ms"].as_u64().unwrap())
            .collect();
        assert!(answers[1].0 >= refused.at_ms);
        assert!(
            answers[2].0 >= holds[0],
            "asked again before routing's time"
        );
        assert!(
            answers[3].0 >= holds[1],
            "asked again before routing's time"
        );
        assert!(answered.at_ms >= answers[3].0, "sent before the offer");

        // The plugin was told what routing waits for, and the run showed the wait.
        let told: Vec<Value> = self
            .plugin_rows("answer")
            .iter()
            .map(|answer| answer["refused"].clone())
            .filter(Value::is_object)
            .collect();
        let expected: Vec<Value> = holds
            .iter()
            .map(|until| {
                json!({"code": "concurrency_full", "routing_code": "account_pool_exhausted",
                    "reason": "saved_reset", "resets_at_ms": until})
            })
            .collect();
        assert_eq!(told, expected);
        for until in &holds {
            assert!(
                turn.statuses.iter().any(|(_, status)| {
                    status["state"] == "paused"
                        && status["awaits"]["party"] == "runner"
                        && status["awaits"]["reason"] == "concurrency_full"
                        && status["awaits"]["next_ms"] == *until
                }),
                "the run never said that it waits until {until}: {:?}",
                turn.statuses
            );
        }

        assert_same_prompt(refused, answered, &requests);
    }

    /// Routing had no account: the turn ended on the usage limit without a wait.
    pub(crate) fn check_the_turn_ended_on_the_limit(&self, turn: &Turn, transport: &str) {
        let end = turn.end();
        assert_eq!(end["state"], "error", "{end}");
        let error = &end["error"];
        assert_eq!(error["provider_code"], "account_limit_exhausted", "{end}");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("usage limit"), "{end}");
        assert!(!message.contains(['{', '<']), "{end}");
        // The caller is told when to come back: OpenCode 2's error has the provider's reset
        // time, Pi's the wait that routing named, which the script made equally long.
        assert_eq!(end["awaits"]["party"], "caller", "{end}");
        let back = end["awaits"]["next_ms"].as_u64().unwrap();
        assert!(back.abs_diff(self.resets_at * 1000) < 60_000, "{end}");
        turn.check_one_turn(0);
        assert!(
            turn.waits().iter().all(|status| status["state"] == "error"),
            "something waited: {:?}",
            turn.statuses
        );
        let requests = self.turns_requests(transport, &["tool_call", "refused"]);
        self.check_questions(&requests[1], 1);
        let took = turn.statuses.last().unwrap().0 - requests[1].at_ms;
        assert!(took < 3_000, "the turn ended {took} ms after its refusal");
    }
}

impl Turn {
    /// One prompt, one tool call and `answers` whole replies.
    fn check_one_turn(&self, answers: usize) {
        let count = |text: &str| {
            self.rows
                .iter()
                .filter(|row| row.to_string().contains(text))
                .count()
        };
        assert_eq!(count(PROMPT), 1, "{:?}", self.rows);
        assert_eq!(count(ANSWER), answers, "{:?}", self.rows);
        let prompts = self.rows.iter().filter(|row| row["role"] == "user").count();
        assert_eq!(prompts, 1, "{:?}", self.rows);
    }
}
