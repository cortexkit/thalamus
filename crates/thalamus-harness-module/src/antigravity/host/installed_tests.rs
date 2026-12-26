//! A host that looks for its program, with a stand-in agent that resumes any session and
//! answers no prompt.
use super::*;
use crate::antigravity::layouts::tests::image;
use crate::harness_discovery::DiscoverableHarness::Antigravity as AGENT;
use crate::harness_install::ErrorCode;
use crate::harness_ops::tests::{until, Rig};
use crate::harness_programs::Programs;
use crate::runner::program_refusal::NoProgram;
use crate::runner::stand_in::{self, owner};
use crate::runner::{Binding, Refusal, HOST_START_EXTENSION};
use crate::RunnerAssembly;
use std::fs;

const ANTIGRAVITY: &str = "antigravity-gemini-4-neon";

/// An agent of `version` that names itself in `log` when it is started.
fn agent(log: &Path, version: &str) -> Vec<u8> {
    image(&format!(
        r##"#!/bin/sh
[ "$1" = --version ] && {{ echo {version}; exit; }}
echo {version} >> '{log}'
while read -r line; do
  id=${{line#*\"id\":}}; id=${{id%%,*}}
  case $line in
    *'"method":"initialize"'*) result='{{"protocolVersion":1,"agentInfo":{{"version":"{version}"}},"authMethods":[{{"id":"gateway"}}]}}';;
    *'"method":"session/resume"'*) native=${{line#*\"sessionId\":\"}}; native=${{native%%\"*}}; result="{{\"sessionId\":\"$native\"}}";;
    *) result='{{}}';;
  esac
  printf '{{"jsonrpc":"2.0","id":%s,"result":%s}}\n' "$id" "$result"
done
exit"##,
        log = log.display()
    ))
}

struct Module {
    rig: Rig,
    programs: Arc<Programs>,
    fixture: stand_in::Fixture,
    host: Arc<AntigravityHost>,
    runner: Arc<Runner>,
    _running: crate::wire::Antigravity,
}

impl Module {
    async fn new() -> Self {
        let rig = Rig::for_wire_with_list(json!({"antigravity": {"default": "1.6.1", "versions": [
            {"version": "1.6.1", "label": "verified"},
            {"version": "1.0.0", "label": "known_broken", "reason": "Loses the last message"}
        ]}}));
        let programs = Programs::new(rig.reader.clone());
        let fixture = stand_in::fixture();
        let host = AntigravityHost::installed(fixture.ledger.clone(), programs.clone());
        let runner = Runner::with_hosts(
            fixture.store.clone(),
            crate::high_water::test_handle(&fixture.store),
            fixture.ledger.clone(),
            [(HARNESS.into(), host.clone() as Arc<dyn Host>)].into(),
            Some(Arc::new(stand_in::ProviderHandle(fixture.provider.clone()))),
        )
        .unwrap();
        host.attach_runner(&runner);
        let payer = crate::payer::Payer::open_declaring(
            fixture._dir.path(),
            None,
            [crate::payer::ANTIGRAVITY].into(),
        )
        .unwrap();
        runner.enable_payer(payer).unwrap();
        // Nothing listens there: the stand-in agent asks for no model.
        let upstream = crate::antigravity::ports::Upstream::Loopback {
            addr: ([127, 0, 0, 1], 9).into(),
            synthetic_account: true,
        };
        let deps = crate::antigravity::ports::deps(&runner, &host, upstream, None).unwrap();
        let running =
            crate::wire::start_antigravity_with_deps(&runner, &fixture.ledger, host.clone(), deps)
                .await
                .unwrap();
        Self {
            rig,
            programs,
            fixture,
            host,
            runner,
            _running: running,
        }
    }

    /// A new chat. `harness.host_start` starts the agent on it at once, by the agent's own
    /// name for the chat.
    fn binding(&self) -> Binding {
        let mut binding = owner();
        binding.identity.harness = HARNESS.into();
        binding.identity.session = Uuid::new_v4().to_string();
        binding.set_folder(self.fixture._dir.path());
        binding
    }

    async fn call(&self, binding: &Binding, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        Box::pin(self.runner.dispatch(binding, body.as_bytes()))
            .await
            .map(|reply| serde_json::from_str(&reply).unwrap())
    }

    async fn host_start(&self, binding: &Binding) -> Result<Value, Refusal> {
        let plan: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
        ))
        .unwrap();
        let model = json!({"provider": "google", "model": ANTIGRAVITY});
        let params = json!({"send_id": "start", "plan": plan, "model": model});
        self.call(binding, HOST_START_EXTENSION, params).await
    }

    fn own(&self, agent: &[u8]) -> PathBuf {
        self.rig.executable("bin/agy.exe", agent)
    }

    fn removable(&self) -> bool {
        match self.rig.store().check_remove_busy(AGENT) {
            Ok(()) => true,
            Err(error) => {
                assert_eq!(error.kind, ErrorCode::Busy);
                false
            }
        }
    }

    fn served(&self) -> Value {
        self.serves("harnesses")
    }

    fn serves(&self, member: &str) -> Value {
        let mut description = json!({});
        self.runner
            .serves
            .describe(&json!({"serves": true}), &mut description);
        description["serves"][member][HARNESS].clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_work_is_refused_before_it_is_recorded_until_a_program_is_there() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    let chat = module.binding();
    let send = json!({"send_id": "one", "prompt": "hi",
        "model": {"provider": "google", "model": ANTIGRAVITY}});
    for (code, message, copy) in [
        (
            "harness_not_installed",
            "Antigravity isn't installed on this computer",
            None,
        ),
        (
            "harness_broken",
            "Loses the last message",
            Some(agent(&log, "1.0.0")),
        ),
    ] {
        if let Some(copy) = copy {
            module.own(&copy);
        }
        for refusal in [
            module.call(&chat, "session.send", send.clone()).await,
            module.host_start(&chat).await,
        ] {
            let refusal = refusal.unwrap_err();
            assert_eq!(
                (refusal.code.as_str(), refusal.message.as_str()),
                (code, message)
            );
            assert_eq!(
                refusal.detail,
                Some(json!({"subject": {"harness": "antigravity"}}))
            );
        }
        let reference = chat.session_ref().unwrap();
        assert!(module.runner.session(&reference).unwrap().is_none());
        module
            .call(&chat, "role.describe", json!({}))
            .await
            .unwrap();
    }

    // This build knows no 1.7.0. The same chat starts with it, with no restart.
    let own = module.own(&agent(&log, "1.7.0"));
    module.host_start(&chat).await.unwrap();
    until(|| fs::read_to_string(&log).is_ok_and(|log| log == "1.7.0\n")).await;

    // What its process takes needs no program any more, and a new chat does.
    fs::remove_file(own).unwrap();
    let key = module
        .runner
        .session(&chat.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .key;
    until(|| module.host.program_refusal(Some(&key)).is_none()).await;
    let check = module.host.program_refusal(None).unwrap();
    assert_eq!(check.await, Some(NoProgram::NotInstalled));
    module.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_keeps_its_copy_pinned_and_the_next_process_takes_the_persons() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    let starts = || fs::read_to_string(&log).unwrap_or_default();
    module
        .rig
        .selected_copy(HARNESS, "1.7.0", "antigravity", &agent(&log, "1.7.0"));
    module.host_start(&module.binding()).await.unwrap();
    until(|| starts() == "1.7.0\n").await;
    assert!(!module.removable(), "a running agent lost its pin");

    module.own(&agent(&log, "1.8.0"));
    module.host_start(&module.binding()).await.unwrap();
    until(|| starts() == "1.7.0\n1.8.0\n").await;
    assert!(!module.removable(), "the first agent still runs");

    // Every program that ran left what its chats are read with.
    let layouts = fs::read_dir(module.programs.root().join("antigravity/step-layouts")).unwrap();
    assert_eq!(layouts.count(), 2);

    module.host.shutdown().await;
    until(|| module.removable()).await;
    module.rig.store().remove(AGENT).unwrap();
}

/// The agent is stopped by dropping it, so nobody waits for its exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_an_agent_that_is_not_waited_for_holds_its_copy_until_it_is_gone() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    let entry = module
        .rig
        .selected_copy(HARNESS, "1.7.0", "antigravity", &agent(&log, "1.7.0"));
    let folder = module.rig.path("process");
    fs::create_dir(&folder).unwrap();
    let mut child = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    let running = thalamus_harness::process_identity::read_identity(child.id())
        .unwrap()
        .unwrap();
    crate::claude_code::process::record_launch(&folder, &running).unwrap();
    let program = module.programs.launch(AGENT).await.ok().unwrap();
    assert_eq!(program.path, entry);
    let mut hold = Hold::new(program.pin, &folder);
    hold.release_if_gone();
    drop(hold);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!module.removable(), "the process still runs");
    child.kill().unwrap();
    child.wait().unwrap();
    until(|| module.removable()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_serves_models_only_while_a_program_can_run() {
    let module = Module::new().await;
    until(|| module.served() == json!([])).await;
    let own = module.own(&agent(&module.rig.path("starts"), "1.7.0"));
    module.rig.reader.status(b"{}").await.unwrap();
    until(|| module.served()[0]["provider"] == "google").await;
    fs::remove_file(own).unwrap();
    module.host_start(&module.binding()).await.unwrap_err();
    until(|| module.served() == json!([])).await;
}

/// A moved chat's steps are written by this module, in the form of the releases it knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_a_moved_chat_needs_a_release_this_build_knows() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    module.own(&agent(&log, "1.7.0"));
    let steps = tempfile::tempfile().unwrap();
    let model = OpenModel {
        id: ANTIGRAVITY.into(),
        provider: "google".into(),
    };
    let refused = module
        .host
        .publish_moved(Uuid::new_v4(), &model, steps)
        .await;
    assert_eq!(
        refused.unwrap_err(),
        "Antigravity version 1.7.0 is not supported"
    );
    assert!(!log.exists());
}

/// The agent starts, but refuses the new session. Its folder holds a home and the plan's
/// text, and no chat was recorded that would ever remove it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_a_refused_first_start_leaves_no_folder() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    let folders = || {
        fs::read_dir(module.programs.root().join(HARNESS))
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .filter(|name| name.parse::<Uuid>().is_ok())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    // The stand-in agent answers `session/new` without a session.
    module.own(&agent(&log, "1.7.0"));
    let chat = module.binding();
    let send = json!({"send_id": "one", "prompt": "hi",
        "model": {"provider": "google", "model": ANTIGRAVITY}});
    let refusal = module.call(&chat, "session.send", send).await.unwrap_err();
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        "1.7.0\n",
        "the agent never ran: {refusal:?}"
    );
    assert!(module
        .runner
        .session(&chat.session_ref().unwrap())
        .unwrap()
        .is_none());
    assert!(folders().is_empty(), "{:?}", folders());

    // A chat that did start keeps its folder.
    module.host_start(&module.binding()).await.unwrap();
    assert_eq!(folders().len(), 1);
    module.host.shutdown().await;
}

/// The agent reads a company's settings before anything the module gives it, so it isn't
/// started under settings that send its requests elsewhere, and the chat says why at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_does_not_start_under_a_companys_proxy() {
    let module = Module::new().await;
    let log = module.rig.path("starts");
    let starts = || fs::read_to_string(&log).unwrap_or_default();
    module.own(&agent(&log, "1.7.0"));
    let settings = module.rig.path("admin_settings.json");
    *module.host.company_settings.lock().unwrap() = Some(settings.clone());
    let company = r#"{"proxy":{"address":"http://proxy.example:8080"}}"#;
    let chat = module.binding();
    let reference = chat.session_ref().unwrap();

    fs::write(&settings, company).unwrap();
    let refusal = module.host_start(&chat).await.unwrap_err();
    assert!(refusal.message.contains("through a proxy"), "{refusal:?}");
    assert!(module.runner.session(&reference).unwrap().is_none());
    assert_eq!(starts(), "");
    let models = module.host.publish_models(&module.runner);
    until(|| module.serves("absent") == "not_allowed").await;
    assert_eq!(module.served(), json!([]));
    drop(models);

    // A chat from before the company's settings came, whose agent has to start again.
    fs::remove_file(&settings).unwrap();
    module.host_start(&chat).await.unwrap();
    until(|| starts() == "1.7.0\n").await;
    module.host.open_session(&reference).unwrap().stop().await;
    fs::write(&settings, company).unwrap();
    let sent = module
        .call(
            &chat,
            "session.send",
            json!({"send_id": "one", "prompt": "hi",
                "model": {"provider": "google", "model": ANTIGRAVITY}}),
        )
        .await
        .unwrap();
    let mut result = json!({});
    for _ in 0..100 {
        result = module
            .call(&chat, "run.result", json!({"run_id": sent["run_id"]}))
            .await
            .unwrap();
        if result["state"] == "error" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(
        result["error"]["provider_code"], HOST_POLICY_REFUSED,
        "{result}"
    );
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.contains("admin_settings.json"), "{message}");
    assert_eq!(starts(), "1.7.0\n", "the agent started under the settings");
    module.host.shutdown().await;
}
