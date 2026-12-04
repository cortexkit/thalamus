use super::*;
use std::time::Duration;

const READ_TOOL: &str = "fork_read";
const UNLISTED_TOOL: &str = "fork_unlisted";
const TOOL_OWNER: &str = "prefrontal-core";
const REFUSAL: &str = "This tool isn't available on a quick question.";
const LAST_INSTRUCTION: &str = "Answer now from what you have; no more tools.";
const FRAME: &str = "Answer from the frozen head.";

async fn ask_tools(
    rig: &Rig,
    binding: &super::super::Binding,
    fork: &str,
    question: &str,
) -> Value {
    rig.call(
        binding,
        "session.fork_ask",
        json!({
            "fork_id": fork, "ask_id": question, "question": question,
            "allowed_tools": [READ_TOOL], "framing": FRAME,
        }),
    )
    .await
}

fn provider_calls(rig: &Rig, fork: &str) -> Vec<(String, Value)> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["fork_id"] == fork)
        .cloned()
        .collect()
}

fn requests(rig: &Rig) -> Vec<RawRequest> {
    raw_requests(rig)
        .into_iter()
        .filter(|r| r.path.ends_with("/chat/completions"))
        .collect()
}

fn fork_host(rig: &Rig) -> &crate::opencode2::Opencode2Host {
    rig.running.host()
}

async fn tool_rig(label: &str) -> (Rig, super::super::Binding, String, Arc<crate::payer::Payer>) {
    let folder = crate::tests::scratch::scratch(label);
    std::fs::write(
        folder.join("package.json"),
        r#"{"name":"fork-billing-probe","private":true,"type":"module","main":"index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(folder.join("index.mjs"), BILLING).unwrap();
    let hosts = crate::opencode2::Hosts {
        plugins: vec![folder],
        ..Default::default()
    };
    let rig = Rig::start_hosting(label, None, hosts).await;
    let router = crate::routing::tests::Fake::new();
    *router.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": "acct-fork-probe", "credential_id": "vault:fork-probe"
    }}));
    rig.runner.set_routing(crate::routing::Relay::new(router));
    let payer = crate::payer::Payer::open_declaring(&rig.root, None, ["opencode"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let binding = rig.binding("ses_fork_tools");
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    assert!(describe.get("fork_tools").is_none(), "{describe}");
    let mut config = rig.config.clone();
    config.fork_tools = true;
    crate::opencode2::configure_fork_tools(&rig.runner, &config);
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    assert!(
        describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("fork_tools")),
        "{describe}"
    );
    assert_eq!(describe["fork_tools"]["probe"], "prefix", "{describe}");

    let mut head_plan = plan(&["aft", TOOL_OWNER]);
    head_plan["fork_callers"] = json!(["prefrontal-core"]);
    let providers = head_plan["composition"]["providers"]
        .as_array_mut()
        .unwrap();
    let hosted = providers
        .iter_mut()
        .find(|provider| provider["provider"] == TOOL_OWNER)
        .unwrap();
    for name in [READ_TOOL, UNLISTED_TOOL] {
        hosted["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":name,"capabilities":[]}));
        let key = (TOOL_OWNER.to_string(), name.to_string());
        rig.provider
            .read_only_tools
            .lock()
            .unwrap()
            .insert(key.clone());
        rig.provider.tool_replies.lock().unwrap().insert(
            key,
            json!({"content":[{"type":"text","text":"frozen board result"}]}),
        );
    }
    hosted["tools"]
        .as_array_mut()
        .unwrap()
        .sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    head_plan["composition_digest"] = json!(
        cortexkit_role_tool_provider::catalog::composition_digest(&head_plan["composition"])
            .unwrap()
    );
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Head request.", "send_id":"head", "model":model(), "plan":head_plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let fork = rig.call(&binding, "session.fork_prepare", json!({})).await["fork_id"]
        .as_str()
        .unwrap()
        .to_owned();
    (rig, binding, fork, payer)
}

#[derive(Debug)]
struct Billed {
    attempt: String,
    step: String,
    credential: String,
    account: String,
}

fn payer_rows(payer: &crate::payer::Payer, fork: &str) -> Vec<Billed> {
    let child = format!("ses_fork{}", fork.trim_start_matches("fork_"));
    payer.store().with_read(|connection| connection.prepare(
        "SELECT attempt_id, step_ref, auth_selection, account_ref FROM payer_record WHERE harness='opencode' AND session=?1 AND request_kind='main' ORDER BY seq"
    )?.query_map([child], |row| Ok(Billed {
        attempt: row.get(0)?, step: row.get(1)?, credential: row.get(2)?, account: row.get(3)?,
    }))?.collect()).unwrap()
}

async fn waits_for(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("expected observation never appeared");
}

// The loopback provider reports usage from the request's suffix, just as the probe
// model reports it in the response. Billing sees the fork child's identity and distinct
// request IDs without reading the runner's ask answer.
const BILLING: &str = r#"
let n = 0;
export default { id: "fork-billing-probe", async setup(ctx) {
  await ctx.session.hook("http.request", async ({sessionID, request, kind}) => {
    if (kind !== "primary") return;
    const routing = globalThis[Symbol.for("cortexkit.routing")]?.(sessionID);
    if (!routing) return;
    const {messages} = await request.clone().json();
    const choice = await routing.accountFor({ provider: "probe", modelId: "probe" });
    if (!choice) throw new Error("the stand-in provider received no admitted account");
    let ask = messages.findLastIndex(m => m.role === "user" && m.content !== "Answer now from what you have; no more tools.");
    if (!JSON.stringify(messages[ask]?.content ?? "").includes("FORK_TOOLS_")) ask = -1;
    const steps = ask < 0 ? 0 : messages.slice(ask + 1).filter(m => m.role === "assistant").length;
    const usage = ask < 0 ? { input: 1, output: 1 } : { input: 11 + steps, output: 21 + steps };
    routing.report({ kind: "billing", request_kind: kind, attempt: 1,
      attempt_id: `fork-probe-${++n}`, provider_request_id: `req_fork_probe_${n}`,
      credential_id: choice.credential_id, account_id: choice.account_id,
      provider: "probe", model: "probe", status: 200, outcome: "completed", usage });
  }, { providerID: "probe" });
}};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_OPENCODE2_BIN; loopback model and read-only tool provider"]
async fn real_opencode2_fork_end_keeps_the_ask_waiting_on_its_tool() {
    let (rig, binding, fork, _) = tool_rig("oc2-fork-end-with-tool").await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let question = "FORK_TOOLS_PAIR";
    let ask = ask_tools(&rig, &binding, &fork, question);
    let end_while_held = async {
        waits_for(|| !provider_calls(&rig, &fork).is_empty()).await;
        let ended = rig
            .call(&binding, "session.fork_end", json!({"fork_id":fork}))
            .await;
        assert_eq!(ended, json!({"fork_id":fork,"ended":true}));
        gate.add_permits(1);
    };
    let (answer, ()) = tokio::join!(ask, end_while_held);
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(answer["answer"], "PROBE_DONE", "{answer}");
    let refused = fork_ask(&rig, &binding, &fork, "after-end", "Another question?")
        .await
        .unwrap_err();
    assert_eq!(refused.code, "fork_ended", "{refused:?}");
    assert_eq!(ask_tools(&rig, &binding, &fork, question).await, answer);
    assert_eq!(provider_calls(&rig, &fork).len(), 1);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_OPENCODE2_BIN; loopback model and read-only tool provider"]
async fn real_opencode2_fork_tools_continuation_is_isolated_and_billed() {
    let (rig, binding, fork, payer) = tool_rig("oc2-fork-tools-pair").await;
    let before = head_state(&rig, &binding).await;
    let reference = binding.session_ref().unwrap();
    let cursor = rig.runner.store.last_cursor(&reference).unwrap();
    let mut live = rig
        .runner
        .subscribe(&binding, &json!({"from": "live"}))
        .await
        .unwrap();
    let mut events = Vec::new();
    let captures = requests(&rig);
    let head = captures.last().unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let question = "FORK_TOOLS_PAIR";
    let ask = ask_tools(&rig, &binding, &fork, question);
    let check_while_held = async {
        waits_for(|| !provider_calls(&rig, &fork).is_empty()).await;
        assert_eq!(head_state(&rig, &binding).await, before);
        assert_eq!(rig.runner.store.last_cursor(&reference).unwrap(), cursor);
        typed_events(&rig.runner, &mut live, &mut events);
        assert!(events.is_empty(), "{events:?}");
        gate.add_permits(1);
    };
    let (reply, ()) = tokio::join!(ask, check_while_held);
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    assert_eq!(reply["answer"], "PROBE_DONE", "{reply}");
    assert_usage(&reply, 2, 23, 43);
    let calls = provider_calls(&rig, &fork);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].0, TOOL_OWNER);
    assert_eq!(calls[0].1["name"], READ_TOOL);
    assert!(calls[0].1["call_key"].is_string());
    let step = cortexkit_role_tool_provider::call::step(&calls[0].1)
        .unwrap()
        .expect("fork model call has a position");
    assert_eq!(step.index, 0);
    assert!(step.earlier.is_empty() && step.done.is_empty());
    let sent = requests(&rig);
    let sent = &sent[captures.len()..];
    assert_eq!(sent.len(), 2);
    for (n, request) in sent.iter().enumerate() {
        let (suffix, moved) = appended_to(&head.body, &request.body).unwrap();
        assert_eq!(moved, None);
        assert_eq!(suffix[0]["role"], "assistant");
        assert_eq!(suffix[1]["role"], "user");
        assert_eq!(suffix[1]["content"], format!("{FRAME}\n\n{question}"));
        assert_eq!(request.body.matches(question).count(), 1);
        if n == 0 {
            assert_eq!(suffix.len(), 2);
        } else {
            assert_eq!(suffix.len(), 6, "{suffix:?}");
            for id in ["call_fork_0_1", "call_fork_0_2"] {
                assert!(
                    suffix.iter().any(|m| m["role"] == "tool"
                        && m["tool_call_id"] == id
                        && m["content"] == REFUSAL),
                    "{suffix:?}"
                );
            }
            assert!(
                suffix
                    .iter()
                    .any(|m| m["role"] == "tool" && m["content"] == "frozen board result"),
                "{suffix:?}"
            );
        }
    }
    waits_for(|| payer_rows(&payer, &fork).len() == 2).await;
    let rows = payer_rows(&payer, &fork);
    assert_ne!(rows[0].attempt, rows[1].attempt);
    assert_ne!(rows[0].step, rows[1].step);
    let child = format!("ses_fork{}", fork.trim_start_matches("fork_"));
    let history = server_api(
        &rig,
        "GET",
        &format!("/api/session/{child}/message?order=asc&limit=50"),
        None,
    );
    assert!(history.to_string().contains(&step.message_id), "{history}");
    for (row, input, output) in [(&rows[0], 11, 21), (&rows[1], 12, 22)] {
        assert_eq!(row.credential, "vault:fork-probe");
        assert_eq!(row.account, "acct-fork-probe");
        let billed = history["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["id"] == row.step)
            .unwrap();
        assert_eq!(billed["tokens"]["input"], input, "{billed}");
        assert_eq!(billed["tokens"]["output"], output, "{billed}");
    }
    assert_eq!(head_state(&rig, &binding).await, before);
    assert_eq!(rig.runner.store.last_cursor(&reference).unwrap(), cursor);
    typed_events(&rig.runner, &mut live, &mut events);
    assert!(events.is_empty(), "{events:?}");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_OPENCODE2_BIN; loopback model and read-only tool provider"]
async fn real_opencode2_fork_tools_eighth_request_is_final() {
    let (rig, binding, fork, _) = tool_rig("oc2-fork-tools-eight").await;
    let captures = requests(&rig);
    let head = captures.last().unwrap();
    let reply = ask_tools(&rig, &binding, &fork, "FORK_TOOLS_LOOP").await;
    assert_eq!(reply["finish"], "step_limit", "{reply}");
    assert_eq!(reply["answer"], "Before call 8.", "{reply}");
    assert_usage(&reply, 8, 116, 196);
    assert_eq!(provider_calls(&rig, &fork).len(), 7);
    let sent = requests(&rig);
    let sent = &sent[captures.len()..];
    assert_eq!(sent.len(), 8);
    for (index, request) in sent.iter().enumerate() {
        let (suffix, _) = appended_to(&head.body, &request.body).unwrap();
        assert_eq!(
            request.body.matches(LAST_INSTRUCTION).count(),
            usize::from(index == 7)
        );
        if index == 7 {
            assert_eq!(suffix.last().unwrap()["role"], "user");
            assert_eq!(suffix.last().unwrap()["content"], LAST_INSTRUCTION);
        }
    }
    let next = ask_tools(
        &rig,
        &binding,
        &fork,
        "successor after committed tool results",
    )
    .await;
    assert_eq!(next["finish"], "end_turn", "{next}");
    let req = requests(&rig).pop().unwrap();
    assert!(req.body.contains(REFUSAL), "{}", req.body);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_OPENCODE2_BIN; loopback model and blocked read-only provider"]
async fn real_opencode2_fork_tools_timeout_keeps_the_completed_request() {
    let (rig, binding, fork, payer) = tool_rig("oc2-fork-tools-timeout").await;
    let forks = fork_host(&rig).forks();
    forks.set_test_ask_limit(Duration::from_secs(5));
    *rig.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let question = "FORK_TOOLS_BLOCKED";
    let reply = ask_tools(&rig, &binding, &fork, question).await;
    assert_eq!(reply["finish"], "model_error", "{reply}");
    assert_usage(&reply, 1, 11, 21);
    let calls = provider_calls(&rig, &fork);
    assert_eq!(calls.len(), 1, "{calls:?}");
    let key = calls[0].1["call_key"].clone();
    waits_for(|| {
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, request)| {
                request["name"] == "tool.withdraw" && request["arguments"]["call_key"] == key
            })
    })
    .await;
    waits_for(|| payer_rows(&payer, &fork).len() == 1).await;
    let next = ask_tools(&rig, &binding, &fork, "successor after timeout").await;
    assert_eq!(next["finish"], "end_turn", "{next}");
    let req = requests(&rig).pop().unwrap();
    assert!(!req.body.contains(question), "{}", req.body);
    waits_for(|| payer_rows(&payer, &fork).len() == 2).await;
    rig.running.shutdown().await;
}

fn assert_usage(reply: &Value, steps: u64, input: u64, output: u64) {
    assert_eq!(reply["usage"]["steps"], steps, "{reply}");
    assert_eq!(reply["usage"]["input_tokens"], input, "{reply}");
    assert_eq!(reply["usage"]["output_tokens"], output, "{reply}");
}
