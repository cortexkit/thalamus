//! Model selections and independent router/provider ingress for the running-turn cases.

use super::{error, model, Subject};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner_conformance::{
    MidRunModelFixture, MidRunModelIngress as Ingress, MidRunModelStage as Stage,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

pub(super) const RESTART: &str = "mid_run_model_restart_keeps_the_durable_choice";
const FREE: &str = "mid_run_model_no_cost_means_no_question";
const ORIGINAL_EFFORT: &str = "medium";
const NEW_EFFORT: &str = "high";

pub(crate) fn case_enabled(case: &str) -> bool {
    case.starts_with("mid_run_model_")
}

pub(super) fn session_enabled(session: &str) -> bool {
    session.starts_with("cf-mid_run_model_")
}

pub(crate) fn effort_case(case: &str) -> bool {
    case == FREE
}

fn effort_session(session: &str) -> bool {
    session
        .strip_prefix("cf-")
        .and_then(|label| label.rsplit_once('-'))
        .is_some_and(|(case, _)| effort_case(case))
}

pub(super) fn opencode_efforts(config: &mut Value) {
    let models = config["providers"]["provider"]["conformance"]["models"]
        .as_object_mut()
        .expect("scripted OpenCode models");
    for model in models.values_mut() {
        model["reasoning"] = json!(true);
        model["variants"] = json!({
            (ORIGINAL_EFFORT): {"reasoningEffort": ORIGINAL_EFFORT},
            (NEW_EFFORT): {"reasoningEffort": NEW_EFFORT},
        });
    }
}

pub(crate) fn stage_pi_efforts(models: &Path) -> Result<(), HarnessError> {
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(models).map_err(error)?).map_err(error)?;
    let models_list = config["providers"]["conformance"]["models"]
        .as_array_mut()
        .ok_or_else(|| error("scripted Pi models are missing"))?;
    for model in models_list {
        model["reasoning"] = json!(true);
        model["compat"]["supportsReasoningEffort"] = json!(true);
    }
    super::json_file(models, &config)
}

pub(crate) fn needs_pi_routing(case: &str) -> bool {
    matches!(
        case,
        "mid_run_model_refusal_explains_why_and_the_turn_continues"
            | "mid_run_model_waiting_run_starts_with_the_new_model"
            | "mid_run_model_waiting_run_stays_waiting_if_the_change_fails"
            | "mid_run_model_unknown_outcome_never_retries_on_the_old_model"
            | "mid_run_model_a_newer_choice_overtakes_the_account_question"
    )
}

pub(crate) fn needs_pi_retry(case: &str) -> bool {
    case == "mid_run_model_refusal_explains_why_and_the_turn_continues"
}

pub(crate) fn stage_pi_auth(
    auth: &Path,
    repo: &Path,
    address: &str,
    models: usize,
) -> Result<(), HarnessError> {
    let ai = repo.join("pi-extension/thalamus/node_modules/@earendil-works/pi-ai");
    let models = (0..models)
        .map(|id| format!("script-{id}"))
        .collect::<Vec<_>>();
    super::json_file(
        &auth.join("mid-run-model.json"),
        &json!({"baseUrl":format!("http://{address}/v1"), "ai":ai, "models":models}),
    )?;
    std::fs::rename(auth.join("index.js"), auth.join("plan-notes.js")).map_err(error)?;
    std::fs::write(auth.join("index.js"), PI_ROUTE_AUTH).map_err(error)
}

// Route at the auth boundary, then let the same Pi provider serialize and send the request.
const PI_ROUTE_AUTH: &str = r#"
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import planNotes from "./plan-notes.js";

const config = JSON.parse(readFileSync(new URL("./mid-run-model.json", import.meta.url), "utf8"));
const { createAssistantMessageEventStream } = await import(pathToFileURL(`${config.ai}/dist/index.js`).href);
const { streamSimple: streamOpenAI } = await import(pathToFileURL(`${config.ai}/dist/api/openai-completions.js`).href);
const routing = Symbol.for("cortexkit.routing");

export default function routedConformance(pi) {
  planNotes(pi);
  pi.registerProvider("conformance", {
    baseUrl: config.baseUrl, api: "openai-completions", apiKey: "local-test-only",
    models: config.models.map(id => ({ id, name: id, reasoning: false, input: ["text"],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 1048576, maxTokens: 32768,
      compat: { sendSessionAffinityHeaders: true } })),
    streamSimple(model, context, options) {
      const out = createAssistantMessageEventStream();
      void (async () => {
        const handle = globalThis[routing]?.(options.sessionId);
        const choice = await handle?.accountFor({ provider: model.provider, modelId: model.id, refusals: true, step: "main" });
        if (choice?.credential_id !== "kit-credential") {
          throw new Error(`routing did not admit the loopback account: ${choice?.refused?.routing_code ?? "no account"}`);
        }
        for await (const event of streamOpenAI(model, context, options)) out.push(event);
        out.end();
      })().catch(error => {
        const message = { role: "assistant", content: [], api: model.api, provider: model.provider, model: model.id,
          usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
          stopReason: "error", errorMessage: String(error), timestamp: Date.now() };
        out.push({ type: "error", reason: "error", error: message });
        out.end();
      });
      return out;
    },
  });
}
"#;

#[derive(Default)]
pub(crate) struct Boundary {
    sessions: BTreeMap<String, Session>,
    // The alternate ids are registered in the same host catalogue as the initial id.
    by_model: BTreeMap<String, String>,
    by_admission: BTreeMap<String, String>,
}

struct Session {
    fixture: MidRunModelFixture,
    model_stages: BTreeMap<String, Stage>,
    entries: Vec<Entry>,
    run_by_admission: BTreeMap<String, String>,
    sends: Vec<Send>,
}

struct Send {
    id: String,
    start: usize,
    run: Option<String>,
}

#[derive(Debug)]
enum Entry {
    Admission {
        id: String,
        model: PlanModel,
        card: Option<String>,
    },
    Finished {
        id: String,
        run: String,
    },
    Release(String),
    Request(String),
}

pub(super) fn fixture(
    subject: &Subject,
    session: &str,
) -> Result<Option<MidRunModelFixture>, HarnessError> {
    if !session_enabled(session) {
        return Ok(None);
    }
    let initial = subject.model(session);
    let provider = subject.model_provider(session, &initial);
    let mut state = subject.model.shared.0.lock().unwrap();
    if let Some(existing) = state.mid_run_models.sessions.get(session) {
        return Ok(Some(existing.fixture.clone()));
    }
    let effort_only = effort_session(session);
    let selected = if effort_only {
        initial.clone()
    } else {
        model::model_id(&mut state, &format!("{session}/selected"))
    };
    let alternate = model::model_id(&mut state, &format!("{session}/alternate"));
    let mut initial = PlanModel::new(provider, initial);
    let mut selected = PlanModel::new(provider, selected);
    if effort_only {
        initial.variant = Some(ORIGINAL_EFFORT.into());
        selected.variant = Some(NEW_EFFORT.into());
    }
    let explicit = json!({"model":initial});
    let fixture = MidRunModelFixture::new(initial, selected, PlanModel::new(provider, alternate))
        .with_explicit_selection(explicit.as_object().unwrap().clone());
    state.mid_run_models.register(session, fixture.clone());
    Ok(Some(fixture))
}

pub(super) async fn stage(
    subject: &Subject,
    session: &str,
    model: &PlanModel,
    stage: Stage,
) -> Result<bool, HarnessError> {
    match stage {
        Stage::StopBeforeRequest | Stage::AwaitStop => {
            if subject.host != super::Host::OpenCode2 {
                return Ok(false);
            }
            stop_before_request(subject, stage).await
        }
        Stage::WaitForAccount
        | Stage::RefuseAdmission
        | Stage::HoldAdmission
        | Stage::ReleaseAdmission => {
            super::routing_fixture::stage_mid_run_model(&subject.model.shared, model, stage)
        }
        Stage::RefuseUnchargedRequest | Stage::LoseRequestOutcome => {
            let mut state = subject.model.shared.0.lock().unwrap();
            let fixture = state
                .mid_run_models
                .sessions
                .get_mut(session)
                .ok_or_else(|| error("no mid-run model fixture for the session"))?;
            fixture.model_stages.insert(model.model.clone(), stage);
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Verify that the stopped runner belongs to this case's daemon and state folder.
/// Keep the OpenCode server running for the replacement runner to reuse.
async fn stop_before_request(subject: &Subject, stage: Stage) -> Result<bool, HarnessError> {
    use super::{crash, held_restart, Instance};
    const POINT: &str = "ModelChangeRecorded";
    let state = subject
        .instances
        .lock()
        .unwrap()
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .find(|state| {
            state.data.ends_with(Path::new(RESTART).join("data"))
                && state.daemon.lock().unwrap().is_some()
        })
        .ok_or_else(|| error("no daemon for the model-change restart"))?;
    let root = state.data.parent().unwrap().to_owned();
    let dir = root.join("crash");
    if stage == Stage::StopBeforeRequest {
        crash::arm(&dir, POINT)?;
    } else {
        let pid = crash::reached(&dir, POINT).await?;
        let daemon = state.hold_daemon()?;
        let cut = held_restart::Cut::observe(&root, &pid, &daemon)?;
        crash::signal(&pid, libc::SIGKILL)?;
        cut.wait_killed().await?;
        subject.held_restarts.hold(held_restart::Held {
            instance: Instance { root, state },
            cut,
        });
    }
    Ok(true)
}

impl Boundary {
    pub(super) fn register(&mut self, session: &str, fixture: MidRunModelFixture) {
        for selection in [&fixture.initial, &fixture.selected, &fixture.alternate] {
            self.by_model
                .insert(selection.model.clone(), session.to_owned());
        }
        self.sessions.insert(
            session.to_owned(),
            Session {
                fixture,
                model_stages: BTreeMap::new(),
                entries: Vec::new(),
                run_by_admission: BTreeMap::new(),
                sends: Vec::new(),
            },
        );
    }

    pub(crate) fn script_model<'a>(&'a self, model: &'a str) -> &'a str {
        self.by_model.get(model).map_or(model, |session| {
            &self.sessions[session].fixture.initial.model
        })
    }

    pub(crate) fn selection(&self, model: &str) -> Option<&PlanModel> {
        let fixture = &self.sessions.get(self.by_model.get(model)?)?.fixture;
        [&fixture.initial, &fixture.selected, &fixture.alternate]
            .into_iter()
            .find(|selection| selection.model == model)
    }

    pub(crate) fn request_selection(
        &self,
        request: &Value,
    ) -> Option<cortexkit_role_llm_runner::read::HeadModel> {
        let id = request["model"].as_str()?;
        let selection = self.selection(id)?;
        let model = cortexkit_role_llm_runner::read::HeadModel::new(selection.provider.clone(), id);
        let effort = request["reasoning_effort"]
            .as_str()
            .or_else(|| request["output_config"]["effort"].as_str());
        Some(
            match effort.filter(|_| effort_session(&self.by_model[id])) {
                Some(effort) => model.with_variant(effort),
                None => model,
            },
        )
    }

    pub(crate) fn model_request(&mut self, model: &str) -> Option<Stage> {
        let session = self.by_model.get(model)?;
        let state = self.sessions.get_mut(session).unwrap();
        state.push(session, Entry::Request(model.to_owned()));
        state.model_stages.remove(model)
    }

    pub(crate) fn starting_send(&mut self, session: &str, id: &str) {
        if let Some(state) = self.sessions.get_mut(session) {
            if !state.sends.iter().any(|send| send.id == id) {
                state.sends.push(Send {
                    id: id.into(),
                    start: state.entries.len(),
                    run: None,
                });
            }
        }
    }

    pub(crate) fn route_reply(
        &mut self,
        session: &str,
        method: &str,
        params: &Value,
        answer: &Value,
    ) {
        let Some(state) = self.sessions.get_mut(session) else {
            return;
        };
        let (send, run) = match method {
            "session.send" | "session.send_status" => {
                let id = params["send_id"].as_str();
                (
                    state
                        .sends
                        .iter_mut()
                        .find(|send| Some(send.id.as_str()) == id),
                    answer["run_id"].as_str(),
                )
            }
            "session.head" => {
                let run = answer["last_run_state"]["run_id"].as_str();
                let Some((send, earlier)) = state.sends.split_last_mut() else {
                    return;
                };
                // While a send is pending, Head can still name the preceding run.
                // Only use it when the run differs from every identified earlier send.
                if send.run.is_some()
                    || !earlier
                        .iter()
                        .all(|other| other.run.as_deref().is_some_and(|id| Some(id) != run))
                {
                    return;
                }
                (Some(send), run)
            }
            _ => return,
        };
        if let (Some(send), Some(run)) = (send, run) {
            send.run = Some(run.to_owned());
        }
    }
}

impl Session {
    fn push(&mut self, session: &str, entry: Entry) {
        if std::env::var("KIT_KEEP_LOGS").as_deref() == Ok("1") {
            eprintln!(
                "KIT_MODEL_INGRESS {session} {} {entry:?}",
                self.entries.len()
            );
        }
        self.entries.push(entry);
    }
}

/// Keep an owned handle to each loopback connection. tiny_http erases the socket
/// behind `Write`; dropping that writer alone leaves a keep-alive connection open.
pub(crate) struct ModelSockets {
    connections: Arc<Mutex<BTreeMap<SocketAddr, TcpStream>>>,
    stopping: Arc<AtomicBool>,
    listener: Option<std::thread::JoinHandle<()>>,
}

impl ModelSockets {
    pub(crate) fn listen(server: SocketAddr) -> (Self, String) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let connections = Arc::new(Mutex::new(BTreeMap::new()));
        let stopping = Arc::new(AtomicBool::new(false));
        let (sockets, stop) = (connections.clone(), stopping.clone());
        let listener = std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((client, _)) => {
                        let Ok(upstream) = TcpStream::connect(server) else {
                            continue;
                        };
                        let key = upstream.local_addr().unwrap();
                        sockets
                            .lock()
                            .unwrap()
                            .insert(key, client.try_clone().unwrap());
                        let sockets = sockets.clone();
                        std::thread::spawn(move || {
                            let mut to_client = client.try_clone().unwrap();
                            let mut from_server = upstream.try_clone().unwrap();
                            std::thread::scope(|scope| {
                                scope.spawn(|| copy_then_close(client, upstream));
                                let _ = std::io::copy(&mut from_server, &mut to_client);
                                let _ = to_client.shutdown(Shutdown::Both);
                            });
                            sockets.lock().unwrap().remove(&key);
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("loopback accept: {error}"),
                }
            }
        });
        (
            Self {
                connections,
                stopping,
                listener: Some(listener),
            },
            address,
        )
    }

    pub(crate) fn disconnect(&self, peer: &SocketAddr) {
        if let Some(client) = self.connections.lock().unwrap().get(peer) {
            let _ = client.shutdown(Shutdown::Both);
        }
    }
}

fn copy_then_close(mut client: TcpStream, mut server: TcpStream) {
    let _ = std::io::copy(&mut client, &mut server);
    let _ = server.shutdown(Shutdown::Write);
}

impl Drop for ModelSockets {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Relaxed);
        if let Some(listener) = self.listener.take() {
            let _ = listener.join();
        }
        for socket in self.connections.lock().unwrap().values() {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

pub(crate) fn fault(stage: Stage, request: tiny_http::Request, sockets: Option<&ModelSockets>) {
    match stage {
        Stage::RefuseUnchargedRequest => {
            let payload = json!({"type":"error","error":{"type":"rate_limit_error","message":"scripted account rate limit"}});
            let _ = request.respond(
                tiny_http::Response::from_string(payload.to_string())
                    .with_status_code(429)
                    .with_header(
                        tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
                    ),
            );
        }
        Stage::LoseRequestOutcome => {
            sockets
                .expect("the faulting loopback must own its sockets")
                .disconnect(request.remote_addr().expect("model request must use TCP"));
            drop(request.into_writer());
        }
        _ => unreachable!("not a model request fault"),
    }
}

impl Boundary {
    /// Record the account question before the router can drop the lock to hold its answer.
    pub(crate) fn account_question(&mut self, params: &Value) -> Result<(), HarnessError> {
        let Some(model) = params["model"].as_str() else {
            return Ok(());
        };
        let Some(session) = self.by_model.get(model) else {
            return Ok(());
        };
        let id = params["admission_id"]
            .as_str()
            .ok_or_else(|| error("router question lacks admission_id"))?;
        let provider = params["provider"]
            .as_str()
            .ok_or_else(|| error("router question lacks provider"))?;
        self.by_admission.insert(id.into(), session.clone());
        self.sessions.get_mut(session).unwrap().push(
            session,
            Entry::Admission {
                id: id.into(),
                model: PlanModel::new(provider, model),
                card: params["card"].as_str().map(str::to_owned),
            },
        );
        Ok(())
    }

    pub(crate) fn account_observation(&mut self, params: &Value) -> Result<(), HarnessError> {
        let Some(kind @ ("admission_started" | "run_finished")) = params["kind"].as_str() else {
            return Ok(());
        };
        let Some(id) = params["admission_id"].as_str() else {
            return Ok(());
        };
        let Some(session) = self.by_admission.get(id) else {
            return Ok(());
        };
        let state = self.sessions.get_mut(session).unwrap();
        let run = params["run_id"]
            .as_str()
            .ok_or_else(|| error(format!("{kind} lacks run_id for admission {id}")))?;
        if state
            .run_by_admission
            .get(id)
            .is_some_and(|known| known != run)
        {
            return Err(error(format!(
                "router named conflicting runs for admission {id}"
            )));
        }
        state.run_by_admission.insert(id.into(), run.into());
        if kind == "run_finished" {
            state.push(
                session,
                Entry::Finished {
                    id: id.into(),
                    run: run.into(),
                },
            );
        }
        Ok(())
    }

    pub(crate) fn account_release(&mut self, id: &str) -> bool {
        let Some(session) = self.by_admission.get(id) else {
            return false;
        };
        self.sessions
            .get_mut(session)
            .unwrap()
            .push(session, Entry::Release(id.into()));
        true
    }
}

pub(super) fn ingress(
    subject: &Subject,
    session: &str,
) -> Result<Option<Vec<Ingress>>, HarnessError> {
    let state = subject.model.shared.0.lock().unwrap();
    state
        .mid_run_models
        .sessions
        .get(session)
        .map(Session::ingress)
        .transpose()
}

impl Session {
    fn ingress(&self) -> Result<Vec<Ingress>, HarnessError> {
        let mut latest = BTreeMap::new();
        let mut runs = self.run_by_admission.clone();
        self.entries
            .iter()
            .enumerate()
            .map(|(index, entry)| match entry {
                Entry::Admission { id, model, card } => {
                    let run = runs
                        .get(id)
                        .cloned()
                        .or_else(|| {
                            self.sends
                                .iter()
                                .rev()
                                .find(|send| send.start <= index)
                                .and_then(|send| send.run.clone())
                        })
                        .ok_or_else(|| {
                            error(format!("no run identity for admission {id} at {index}"))
                        })?;
                    runs.insert(id.clone(), run.clone());
                    latest.insert(
                        model.model.as_str(),
                        (id.as_str(), run.clone(), model.clone()),
                    );
                    Ok(Ingress::admission(run, id, model.clone(), card.clone()))
                }
                Entry::Finished { id, run } => Ok(Ingress::run_finished(run, id)),
                Entry::Release(id) => {
                    let run = runs.get(id).ok_or_else(|| {
                        error(format!("no run identity for released admission {id}"))
                    })?;
                    Ok(Ingress::account_release(run, id))
                }
                Entry::Request(model) => {
                    let (id, run, selection) = latest.get(model.as_str()).ok_or_else(|| {
                        error(format!(
                            "no router admission for model request {model} at {index}"
                        ))
                    })?;
                    Ok(Ingress::model_request(run, *id, selection.clone()))
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn boundary() -> Boundary {
        let mut boundary = Boundary::default();
        boundary.register(
            "session",
            MidRunModelFixture::new(
                PlanModel::new("conformance", "before"),
                PlanModel::new("conformance", "after"),
                PlanModel::new("conformance", "latest"),
            ),
        );
        boundary
    }

    fn question(model: &str, id: &str) -> Value {
        json!({"provider":"conformance", "model":model, "admission_id":id, "card":"never"})
    }

    #[test]
    fn mid_run_model_ingress_uses_router_identity_before_the_send_receipt() {
        let mut boundary = boundary();
        boundary.starting_send("session", "send");
        boundary.route_reply(
            "session",
            "session.send",
            &json!({"send_id":"send"}),
            &json!({"run_id":"receipt-run"}),
        );
        boundary
            .account_question(&question("before", "used"))
            .unwrap();
        boundary.model_request("before");
        boundary.account_observation(&json!({"kind":"admission_started", "admission_id":"used", "run_id":"observed-run"})).unwrap();
        boundary
            .account_question(&question("after", "unused"))
            .unwrap();
        assert!(boundary.account_release("unused"));
        boundary
            .account_observation(
                &json!({"kind":"run_finished", "admission_id":"used", "run_id":"observed-run"}),
            )
            .unwrap();

        let before = PlanModel::new("conformance", "before");
        assert_eq!(
            boundary.sessions["session"].ingress().unwrap(),
            [
                Ingress::admission("observed-run", "used", before.clone(), Some("never".into())),
                Ingress::model_request("observed-run", "used", before),
                Ingress::admission(
                    "receipt-run",
                    "unused",
                    PlanModel::new("conformance", "after"),
                    Some("never".into())
                ),
                Ingress::account_release("receipt-run", "unused"),
                Ingress::run_finished("observed-run", "used"),
            ]
        );
    }

    #[test]
    fn mid_run_model_ingress_rejects_an_admission_without_a_run() {
        let mut boundary = boundary();
        boundary.starting_send("session", "earlier");
        boundary.route_reply(
            "session",
            "session.send_status",
            &json!({"send_id":"earlier"}),
            &json!({"run_id":"earlier-run"}),
        );
        boundary.starting_send("session", "pending");
        boundary
            .account_question(&question("after", "unidentified"))
            .unwrap();
        boundary.route_reply(
            "session",
            "session.head",
            &json!({}),
            &json!({"last_run_state":{"run_id":"earlier-run"}}),
        );
        let failure = boundary.sessions["session"].ingress().unwrap_err();
        assert!(
            failure
                .to_string()
                .contains("no run identity for admission unidentified"),
            "{failure:?}"
        );
    }

    #[test]
    fn mid_run_model_activation_includes_restart_but_excludes_other_cases() {
        assert!(case_enabled("mid_run_model_answers_on_the_next_step"));
        assert!(!case_enabled("role_describe_shape"));
        assert!(case_enabled(RESTART));
        assert!(needs_pi_routing(
            "mid_run_model_waiting_run_starts_with_the_new_model"
        ));
        assert!(!needs_pi_routing("mid_run_model_answers_on_the_next_step"));
        assert!(!needs_pi_routing(RESTART));
        assert!(needs_pi_retry(
            "mid_run_model_refusal_explains_why_and_the_turn_continues"
        ));
        assert!(!needs_pi_retry(
            "mid_run_model_unknown_outcome_never_retries_on_the_old_model"
        ));
    }

    #[test]
    fn mid_run_model_effort_is_observed_in_the_wire_request() {
        let mut boundary = Boundary::default();
        let mut first = PlanModel::new("conformance", "script-4");
        first.variant = Some(ORIGINAL_EFFORT.into());
        let mut second = first.clone();
        second.variant = Some(NEW_EFFORT.into());
        boundary.register(
            &format!("cf-{FREE}-1"),
            MidRunModelFixture::new(first, second, PlanModel::new("conformance", "script-5")),
        );
        for (request, expected) in [
            (
                json!({"model":"script-4","reasoning_effort":"medium"}),
                Some("medium"),
            ),
            (
                json!({"model":"script-4","output_config":{"effort":"high"}}),
                Some("high"),
            ),
            (json!({"model":"script-4"}), None),
        ] {
            let model = boundary.request_selection(&request).unwrap();
            assert_eq!(model.variant.as_deref(), expected, "{request}");
        }
    }
}
