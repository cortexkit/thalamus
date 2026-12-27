//! Released Striatum, the pinned daemon, and live Claude Code on synthetic API keys.
use super::staging_cases::no_tools_plan;
use super::*;
use std::io::BufRead;

const SESSION: &str = "routing-spend";
const HOST: &str = "claude-code";
const MODEL: &str = "claude-haiku-5-5";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Case {
    Unchanged,
    KeyChanged,
    PriceChanged,
    OldRunner,
    FirstQuestion,
    DirectVerdict,
    DirectVerdictAfterLease,
}

impl Case {
    fn continuation(self) -> bool {
        self != Self::FirstQuestion && !self.direct()
    }

    fn direct(self) -> bool {
        matches!(self, Self::DirectVerdict | Self::DirectVerdictAfterLease)
    }
}

struct SpendRig {
    rig: Rig,
    _model: Mock,
    case: Case,
    script: Value,
}

fn write_json(root: &Path, file: &str, body: &Value) {
    let path = root.join(file);
    let pending = path.with_extension("pending");
    std::fs::write(&pending, body.to_string()).unwrap();
    std::fs::rename(pending, path).unwrap();
}

fn lines(root: &Path, name: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(root.join(name)).unwrap_or_default();
    // The writer can be appending the last line while we take this snapshot.
    text.split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn key(name: &str) -> String {
    format!("apikey:anthropic:thalamus-fixture-{name}")
}

fn plan(with_tool: bool) -> Value {
    let mut plan = no_tools_plan();
    if with_tool {
        plan["tool_items"] = json!([{"provider":"aft","preset":"worker","params":{}}]);
        plan["composition"]["providers"] = json!([{"provider":"aft","tools":[
            {"name":"read","capabilities":["code.read/v1"]}]}]);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"],)
                .unwrap()
        );
    }
    plan
}

impl SpendRig {
    async fn start(case: Case) -> Self {
        let root = scratch::scratch(&format!("real-routing-{case:?}"));
        let model = start_model(&root);
        let claude = staged(
            "THALAMUS_CLAUDE_CODE_BIN",
            "Claude Code staged by probes/claude-code-linux/fetch.sh",
        );
        let routing = ckdev_binary(staged(
            "THALAMUS_ROUTING_BIN",
            "Striatum v0.1.1 staged by probes/routing-linux/fetch.sh",
        ));
        let cap = root.join("name-final-refusals");
        std::fs::write(&cap, "").unwrap();
        if case != Case::FirstQuestion {
            std::fs::write(root.join("use-tool"), "").unwrap();
        }
        if case.continuation() {
            std::fs::write(root.join("exhaust-initial"), "").unwrap();
        }
        write_json(
            &root,
            "keys.json",
            &if case.continuation() {
                json!(["initial", "approved"])
            } else {
                json!(["initial"])
            },
        );
        write_json(&root, "price.json", &json!(5));
        let script = json!({
            "owner": if case.direct() {"runner"} else {"routing"},
            "card_key": key(if case.continuation() {"approved"} else {"initial"}),
            "reset": thalamus_harness_module::now().0 + 300_000,
            "allowed":false,
        });
        write_json(&root, "budget.json", &script);
        scratch::create_private_dir_all(&root.join("config/cortexkit")).unwrap();
        write_json(
            &root.join("config/cortexkit"),
            "striatum.jsonc",
            &json!({
                "catalog":{"poll_ms":500},
                "accounts":{"strategy":"ordered","order":[key("initial"),key("approved"),key("replacement")]},
                "runners":[{"module":MODULE_ID}],
            }),
        );
        let rig = Rig::start_configured(&root, json!({"claude_code":{
            "executable":claude, "version":thalamus_harness_module::claude_code::process::PINNED_VERSION,
            "plugin":repo().join("claude-code-plugin/thalamus"),
        }}), json!({
            "THALAMUS_TEST_CLAUDE_ROUTING_UPSTREAM":format!("127.0.0.1:{}", model.1),
            "THALAMUS_TEST_ROUTING_FINAL_REFUSALS":cap,
            "THALAMUS_TEST_ROUTING_TRACE":root.join("routing.jsonl"),
        }), None, None, |modules, fixture| {
            modules["striatum"] = json!({"program":routing,"reserved":true,"registration_channel":true,
                "env":{"HOME":root.join("home"),"XDG_CONFIG_HOME":root.join("config")}});
            modules["claustrum"]["env"]["FIXTURE_REAL_ROUTING"] = json!(root);
            modules["prefrontal-core"]["env"]["FIXTURE_ROUTING_SCOPE"] = json!("1");
            for id in ["astrocyte", "fusiform", "aft"] {
                modules[id] = json!({"program":fixture,"reserved":true,"registration_channel":true,
                    "env":{"FIXTURE_EVIDENCE":root.join(id)}});
                if id != "aft" {
                    modules[id]["env"]["FIXTURE_REAL_ROUTING"] = json!(root);
                }
            }
        }).await;
        let test = Self {
            rig,
            _model: model,
            case,
            script,
        };
        test.routing_ready(None).await;
        test
    }

    async fn routing_ready(&self, view: Option<&Value>) {
        let deadline = Instant::now() + Duration::from_secs(75);
        loop {
            let health = request(
                &mut self.rig.control().await,
                1,
                json!({"op":"supervisor.health_probe","module_id":"striatum"}),
            )
            .await;
            if health.as_ref().is_ok_and(|health| {
                let metrics = &health["metrics"];
                let loaded = &metrics["brocaReachability"]["view"];
                metrics["serving"] == true
                    && metrics["pricingReady"] == true
                    && loaded.is_string()
                    && view.is_none_or(|view| loaded == &view.to_string())
            }) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "Striatum did not load view {view:?}, last health {health:?}\n{}",
                self.evidence()
            );
            sleep(Duration::from_millis(250)).await;
        }
    }

    fn evidence(&self) -> String {
        let mut output = format!(
            "{:?}: {}\n{}",
            self.case,
            self.rig.root.display(),
            logs(&self.rig.root)
        );
        for name in [
            "routing.jsonl",
            "astrocyte.jsonl",
            "claustrum.jsonl",
            "requests.jsonl",
        ] {
            let text = std::fs::read_to_string(self.rig.root.join(name)).unwrap_or_default();
            output.push_str(&format!("\n{name}:\n{text}"));
        }
        output
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.rig
            .session_call_for(HOST, SESSION, method, params)
            .await
    }

    async fn send(&self, next: bool) -> Value {
        let params = if next {
            json!({"send_id":"next", "prompt":"routing-next-turn"})
        } else {
            json!({"send_id":"case", "prompt":"routing-case-prompt",
                "model":{"provider":"anthropic","model":MODEL},
                "plan":plan(self.case != Case::FirstQuestion)})
        };
        let sent = self.call("session.send", params).await;
        assert!(
            sent["run_id"].is_string(),
            "session.send: {sent}\n{}",
            self.evidence()
        );
        sent["run_id"].clone()
    }

    async fn status(&self, run: &Value) -> Value {
        self.call("run.status", json!({"run_id":run})).await
    }

    async fn wait_status(&self, run: &Value, wanted: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(85);
        loop {
            let status = self.status(run).await;
            if status["state"] == wanted {
                return status;
            }
            assert!(
                Instant::now() < deadline
                    && !matches!(
                        status["state"].as_str(),
                        Some("completed" | "error" | "interrupted")
                    ),
                "expected {wanted}; run.status: {status}\n{}",
                self.evidence()
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    fn account_calls(&self) -> Vec<(Value, Value)> {
        lines(&self.rig.root, "routing.jsonl")
            .into_iter()
            .filter_map(|line| {
                let request: Value =
                    serde_json::from_str(line["request"].as_str().unwrap()).unwrap();
                (request["params"]["model"] == MODEL || request["params"]["mode"] == "continue")
                    .then(|| (request, line["reply"].clone()))
            })
            .collect()
    }

    fn budget_calls(&self) -> Vec<Value> {
        lines(&self.rig.root, "astrocyte.jsonl")
    }

    fn model_calls(&self, next: bool) -> Vec<Value> {
        lines(&self.rig.root, "requests.jsonl")
            .into_iter()
            .filter(|call| call["next"] == next && (next || call["main"] == true))
            .collect()
    }

    async fn change(&mut self) {
        let root = &self.rig.root;
        if self.case == Case::OldRunner {
            // The old reader takes over an already open strict card. It cannot open
            // such a card itself because it cannot consume a terminal refusal.
            std::fs::remove_file(root.join("name-final-refusals")).unwrap();
        }
        if matches!(
            self.case,
            Case::KeyChanged
                | Case::OldRunner
                | Case::FirstQuestion
                | Case::DirectVerdict
                | Case::DirectVerdictAfterLease
        ) {
            let keys = if self.case.continuation() {
                json!(["initial", "replacement"])
            } else {
                json!(["replacement"])
            };
            write_json(root, "keys.json", &keys);
            if !self.case.direct() {
                self.routing_ready(Some(&keys)).await;
            }
        } else if self.case == Case::PriceChanged {
            write_json(root, "price.json", &json!(20));
            let deadline = Instant::now() + Duration::from_secs(15);
            while !lines(root, "fusiform.jsonl").iter().any(|entry| {
                entry["caller"]["module_id"] == "striatum"
                    && entry["request"]["name"] == "catalog.get"
                    && entry["answer"]["result"]["catalog_version"] == 20
            }) {
                assert!(
                    Instant::now() < deadline,
                    "Striatum did not read the dearer quote\n{}",
                    self.evidence()
                );
                sleep(Duration::from_millis(100)).await;
            }
        }
        if self.case == Case::DirectVerdictAfterLease {
            // Wait past the Claude gateway's 60-second lease without polling a
            // surface that might ask the vault before the budget approval does.
            sleep(Duration::from_secs(65)).await;
        }
        self.script["allowed"] = json!(true);
        write_json(root, "budget.json", &self.script);
    }

    async fn observe_next(&self) {
        let next = self
            .rig
            .session_attempt(
                HOST,
                SESSION,
                "session.send",
                json!({"send_id":"next", "prompt":"routing-next-turn"}),
            )
            .await;
        eprintln!("After the expired lease, the next session.send: {next:?}");
        if let Ok(sent) = next {
            let run = &sent["run_id"];
            if run.is_string() {
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    let status = self.status(run).await;
                    if matches!(
                        status["state"].as_str(),
                        Some("completed" | "error" | "interrupted")
                    ) || Instant::now() >= deadline
                    {
                        eprintln!("After the expired lease, the next run.status: {status}");
                        break;
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            }
        }
        eprintln!("After the next send:\n{}", self.evidence());
    }

    async fn end_event(&self, run: &Value) -> (Value, TcpStream, u16) {
        let (mut stream, channel, epoch) = self.rig.session_route(HOST, SESSION).await.unwrap();
        let data = json!({"method":"session.subscribe","params":{"from":"start"}});
        write_frame(
            &mut stream,
            &Frame::build(
                FrameType::Request,
                Flags::new(false, Priority::Interactive, false),
                channel,
                epoch,
                2,
                data.to_string().into_bytes(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let event = timeout(Duration::from_secs(10), read_end(&mut stream, channel, run))
            .await
            .unwrap_or_else(|_| panic!("the turn published no ending\n{}", self.evidence()));
        (event, stream, channel)
    }
}

fn start_model(root: &Path) -> Mock {
    let mut child = Command::new("python3")
        .arg(repo().join("probes/routing-linux/model.py"))
        .arg(root)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    Mock(child, port.trim().parse().expect("loopback model port"))
}

async fn read_end(stream: &mut TcpStream, channel: u16, run: &Value) -> Value {
    loop {
        let frame = read_frame(stream)
            .await
            .unwrap()
            .expect("subscription connection closed");
        if frame.header.channel != channel || frame.header.corr != 2 {
            continue;
        }
        assert_ne!(
            frame.header.ty,
            FrameType::Error,
            "{}",
            String::from_utf8_lossy(&frame.body)
        );
        if frame.header.ty == FrameType::StreamData {
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if body["event"]["run_id"] == *run && body["event"]["type"] == "run_finished" {
                return body;
            }
        }
    }
}

fn result(reply: &Value) -> Value {
    reply["response"].as_str().map_or(Value::Null, |body| {
        serde_json::from_str::<Value>(body).unwrap()["result"].clone()
    })
}

fn assert_final_error(error: &Value) {
    assert_eq!(error["provider_code"], "account_selection_final", "{error}");
    assert_eq!(error["cause"], "spending_placement_changed", "{error}");
}

async fn run_case(case: Case) {
    let mut test = SpendRig::start(case).await;
    let run = test.send(false).await;
    let paused = test.wait_status(&run, "paused").await;
    assert_eq!(
        paused["reason"],
        "spend_limit",
        "{paused}\n{}",
        test.evidence()
    );
    assert_eq!(
        paused["spend_limit"]["card_id"],
        "fixture-card",
        "{paused}\n{}",
        test.evidence()
    );
    let before = test.model_calls(false);
    assert_eq!(
        before.len(),
        if case.continuation() {
            2
        } else if case == Case::FirstQuestion {
            0
        } else {
            1
        },
        "requests before pause: {before:?}\n{}",
        test.evidence()
    );
    assert!(
        before.iter().all(|call| call["key"] == "initial"),
        "{before:?}"
    );
    let calls = test.account_calls();
    let admission = calls
        .first()
        .unwrap_or_else(|| panic!("no real routing admission\n{}", test.evidence()))
        .0["params"]["admission_id"]
        .clone();
    assert!(admission.is_string(), "{calls:?}");
    let budget = test.budget_calls();
    let card = budget
        .iter()
        .find(|call| call["answer"]["result"]["decision"] == "pending")
        .unwrap_or_else(|| panic!("the fixture did not open a card\n{}", test.evidence()));
    if !case.direct() {
        assert_eq!(card["caller"]["module_id"], "striatum", "{card}");
        assert_eq!(
            card["request"]["params"]["strict_placement"], true,
            "{card}"
        );
    }
    if case.continuation() {
        assert_eq!(
            card["request"]["params"]["credential_id"],
            key("approved"),
            "{card}"
        );
        assert!(
            calls
                .iter()
                .any(|(ask, reply)| ask["params"]["mode"] == "continue"
                    && ask["params"]["admission_id"] == admission
                    && result(reply)["routing_code"] == "spend_limit_reached"),
            "{calls:?}"
        );
    }
    test.change().await;
    if case.direct() {
        let deadline = Instant::now() + Duration::from_secs(65);
        loop {
            if test.budget_calls().iter().skip(budget.len()).any(|call| {
                call["caller"]["module_id"] == MODULE_ID
                    && call["request"]["method"] == "budget.verdict"
                    && call["request"]["params"]["request_id"] == admission
                    && call["answer"]["result"]["decision"] == "allow"
            }) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "no verdict after vault replacement\n{}",
                test.evidence()
            );
            sleep(Duration::from_millis(100)).await;
        }
        // The verdict reply is logged before the runner can apply it. Observe the
        // resumed model request or terminal status, if either becomes visible.
        let visible = Instant::now() + Duration::from_secs(20);
        let mut status = test.status(&run).await;
        while test.model_calls(false).len() == before.len()
            && !matches!(
                status["state"].as_str(),
                Some("completed" | "error" | "interrupted")
            )
            && Instant::now() < visible
        {
            sleep(Duration::from_millis(100)).await;
            status = test.status(&run).await;
        }
        eprintln!(
            "Direct verdict after replacement: {status}\n{}",
            test.evidence()
        );
        if case == Case::DirectVerdictAfterLease {
            test.observe_next().await;
        }
        return;
    }
    if case == Case::OldRunner {
        let deadline = Instant::now() + Duration::from_secs(85);
        loop {
            let calls = test.account_calls();
            if calls
                .iter()
                .skip(2)
                .any(|(_, reply)| result(reply)["detail"]["cause"] == "runner_update_needed")
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "no compatibility hold from real routing\n{}",
                test.evidence()
            );
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            test.status(&run).await["state"],
            "paused",
            "{}",
            test.evidence()
        );
        assert_eq!(test.model_calls(false), before, "{}", test.evidence());
        eprintln!("{}", test.evidence());
        return;
    }
    let state = if case == Case::Unchanged {
        "completed"
    } else {
        "error"
    };
    let status = test.wait_status(&run, state).await;
    let (end, mut stream, channel) = test.end_event(&run).await;
    assert_eq!(end["state"], state, "{end}");
    // A next send changes the subscription source. Look for an unexpected
    // second ending while the subscription is still on the finished turn.
    assert!(
        timeout(
            Duration::from_millis(400),
            read_end(&mut stream, channel, &run)
        )
        .await
        .is_err(),
        "the turn ended twice\n{}",
        test.evidence()
    );
    let calls = test.account_calls();
    let (ask, reply) = calls.last().unwrap();
    assert_eq!(ask["params"]["admission_id"], admission, "{calls:?}");
    if case == Case::Unchanged {
        let offered = result(reply);
        assert_eq!(offered["kind"], "offer", "{reply}");
        assert_eq!(offered["credential_id"], key("approved"), "{reply}");
        let requests = test.model_calls(false);
        assert_eq!(
            requests.len(),
            before.len() + 1,
            "{requests:?}\n{}",
            test.evidence()
        );
        assert_eq!(requests.last().unwrap()["key"], "approved", "{requests:?}");
        assert_eq!(
            requests.last().unwrap()["tool_result"],
            true,
            "{requests:?}"
        );
    } else {
        let refused = if case.continuation() {
            let refused = result(reply);
            assert_eq!(refused["kind"], "refuse", "{reply}");
            assert_eq!(refused["routing_code"], "account_unservable", "{reply}");
            refused
        } else {
            assert_eq!(reply["error"]["code"], "account_unservable", "{reply}");
            reply["error"].clone()
        };
        assert_eq!(
            refused["detail"]["reason"], "spending_placement_changed",
            "{reply}"
        );
        eprintln!("Terminal routing question and reply: {ask}\n{reply}");
        assert_final_error(&status["error"]);
        assert_final_error(&test.call("run.result", json!({"run_id":run})).await["error"]);
        assert_final_error(&test.call("session.head", json!({})).await["last_run_error"]);
        // The published subscription frame carries only the state, not the RunError.
        assert_eq!(end["event"]["reason"], "error", "{end}");
        assert_eq!(test.model_calls(false), before, "{}", test.evidence());
        let next = test.send(true).await;
        assert_ne!(next, run);
        test.wait_status(&next, "completed").await;
        let all_calls = test.account_calls();
        let next_calls = &all_calls[calls.len()..];
        assert!(
            next_calls
                .iter()
                .any(|(ask, reply)| ask["params"]["admission_id"].is_string()
                    && ask["params"]["admission_id"] != admission
                    && result(reply)["account"]["credential_id"].is_string()),
            "{next_calls:?}"
        );
        assert!(
            next_calls
                .iter()
                .all(|(ask, _)| ask["params"]["admission_id"] != admission
                    && ask["params"]["run_id"] != run),
            "the ended run asked routing again\n{}",
            test.evidence()
        );
        assert!(
            test.budget_calls().iter().all(|call| {
                let req = &call["request"];
                req["method"] != "budget.withdraw"
                    && !(req["method"] == "budget.release"
                        && req["params"]["hold_id"]
                            == format!("hold-{}", admission.as_str().unwrap()))
            }),
            "the disputed card or hold was taken back\n{}",
            test.evidence()
        );
    }
    eprintln!("run.status: {status}; end: {end}\n{}", test.evidence());
}

#[tokio::test]
#[ignore = "needs Linux, the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn unchanged_placement_resumes_under_the_same_admission() {
    run_case(Case::Unchanged).await;
}

#[tokio::test]
#[ignore = "needs Linux, the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_new_key_ends_the_turn_without_using_the_old_approval() {
    run_case(Case::KeyChanged).await;
}

#[tokio::test]
#[ignore = "needs Linux, the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_dearer_price_ends_the_turn_without_using_the_old_approval() {
    run_case(Case::PriceChanged).await;
}

#[tokio::test]
#[ignore = "needs Linux, the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_runner_without_the_capability_stays_paused_after_a_key_change() {
    run_case(Case::OldRunner).await;
}

#[tokio::test]
#[ignore = "needs Linux, the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_key_change_while_waiting_for_the_first_admission_ends_the_turn() {
    run_case(Case::FirstQuestion).await;
}

#[tokio::test]
#[ignore = "observes the direct verdict within the gateway's 60-second credential lease; needs the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_direct_budget_pause_records_which_key_is_checked_and_sent() {
    run_case(Case::DirectVerdict).await;
}

#[tokio::test]
#[ignore = "observes the direct verdict after the gateway's credential lease expires; needs the pinned daemon, THALAMUS_ROUTING_BIN and THALAMUS_CLAUDE_CODE_BIN"]
async fn a_direct_budget_pause_outlasts_the_credential_lease() {
    run_case(Case::DirectVerdictAfterLease).await;
}
