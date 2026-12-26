//! The kit's scripted step-transform providers, served as modules of the private daemon, and
//! the plans that name them.
//!
//! The kit makes a provider's module id up while a case runs, so the daemon's configuration
//! can't list it. Each provider connects to the daemon by itself instead, as a module that the
//! daemon doesn't start. It stays up for the whole run, also when the case restarts the daemon
//! or a later plan leaves it out: a runner that still asks it then gets an answer, which the
//! case counts.
use super::{host::Host, native, route};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use cortexkit_role_llm_runner_conformance::{
    HookRefreshPlan, PostToolReply, ScriptedHookProvider, StoredToolResult,
};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::FrameType;
use subc_transport::read_frame;
use tokio::sync::oneshot;

/// The description that the provider gives its tool unless the plan names another
/// (`src/provider.rs`).
const DESCRIPTION: &str = "Return the scripted conformance result";
/// The tool that opens saved outputs (`src/provider.rs`).
const OUTPUT_READ: &str = "conformance_output_read";
const CHANGED_DESCRIPTION: &str = "Say the scripted conformance result once more";

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// The recorded outcome of each call and what the runner cut off its result, by session
/// reference and the model's call id.
type Outcomes = Arc<Mutex<BTreeMap<(String, String), (String, Option<ResultCut>)>>>;

/// A module that is up, as the kit installed it last: a case can install one again with a
/// narrower declaration, which the module then gives.
type Served = Arc<Mutex<ScriptedHookProvider>>;

/// The providers of each session's next plan, and the modules that are up.
#[derive(Default)]
pub struct StepHooks {
    installed: Mutex<BTreeMap<String, Vec<ScriptedHookProvider>>>,
    served: Mutex<BTreeMap<(PathBuf, String), Served>>,
    /// The runner drops a call's outcome from its record once the harness has stored the
    /// result, which has no data for programs. So the records are read all the time.
    outcomes: Outcomes,
    watched: Mutex<BTreeSet<PathBuf>>,
    /// The sessions whose plans offer a tool that opens saved outputs.
    readers: Mutex<BTreeSet<String>>,
}

impl StepHooks {
    /// Keep the results that the runner in `root` records, for [`Self::stored_result`].
    pub fn watch_results(&self, root: PathBuf) {
        if self.watched.lock().unwrap().insert(root.clone()) {
            let outcomes = self.outcomes.clone();
            std::thread::spawn(move || watch(&root, &outcomes));
        }
    }

    /// Put exactly `providers` into the plans of `session` from now on, and serve each of them
    /// on the daemon whose files are in `root`.
    pub async fn install(
        &self,
        root: PathBuf,
        session: &str,
        providers: &[ScriptedHookProvider],
    ) -> Result<bool, HarnessError> {
        self.watch_results(root.clone());
        for provider in providers {
            let module = (root.clone(), provider.module().to_owned());
            let up_already = self.served.lock().unwrap().get(&module).cloned();
            if let Some(served) = up_already {
                *served.lock().unwrap() = provider.clone();
                continue;
            }
            let served = Served::new(Mutex::new(provider.clone()));
            self.served.lock().unwrap().insert(module, served.clone());
            let (up, registered) = oneshot::channel();
            tokio::spawn(serve(root.clone(), served, up));
            tokio::time::timeout(Duration::from_secs(10), registered)
                .await
                .map_err(error)?
                .map_err(error)?;
        }
        let mut installed = self.installed.lock().unwrap();
        installed.insert(session.to_owned(), providers.to_vec());
        Ok(true)
    }

    /// Offer a tool with the tag `output.read/v1` in every plan of `session` from now on.
    pub fn offer_output_read(&self, session: &str) {
        self.readers.lock().unwrap().insert(session.to_owned());
    }

    /// Name the session's providers in `plan`, and none of an earlier plan's, and offer the
    /// tool that opens saved outputs when the case asked for one.
    pub fn add_to(&self, session: &str, plan: &mut Value) {
        if self.readers.lock().unwrap().contains(session) {
            // The provider's catalog answers the tool for this (`src/provider.rs`).
            plan["tool_items"][0]["params"]["output_read"] = json!(true);
            let composition = &mut plan["composition"];
            if let Some(tools) = composition["providers"][0]["tools"].as_array_mut() {
                tools.retain(|tool| tool["name"] != OUTPUT_READ);
                tools.push(json!({"name": OUTPUT_READ,
                    "capabilities": [cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG]}));
            }
            let digest = cortexkit_role_tool_provider::catalog::composition_digest(composition);
            plan["composition_digest"] = json!(digest.unwrap());
        }
        let installed = self.installed.lock().unwrap();
        let Some(providers) = installed.get(session) else {
            return;
        };
        let item = |provider: &ScriptedHookProvider| {
            json!({"provider": provider.module(), "params": {},
                "subscriptions": provider.subscriptions()})
        };
        plan["step_transform_items"] = providers.iter().map(item).collect();
        plan["user_grants"] = json!(providers
            .iter()
            .flat_map(ScriptedHookProvider::grants)
            .collect::<Vec<_>>());
        if let Some(owner) = providers.iter().find(|p| p.is_reduction_owner()) {
            plan["compaction_item"] = json!({"provider": owner.module(), "preset": "conformance"});
        }
    }

    /// `first`, the session's first plan, with the providers installed last and other words
    /// for the scripted tool.
    pub fn refresh_plan(&self, session: &str, first: Option<Value>) -> Option<HookRefreshPlan> {
        let mut plan = first?;
        self.add_to(session, &mut plan);
        plan["tool_items"][0]["params"]["tool_description"] = json!(CHANGED_DESCRIPTION);
        let plan: Map<String, Value> = plan.as_object()?.clone();
        Some(HookRefreshPlan::new(plan, DESCRIPTION, CHANGED_DESCRIPTION))
    }
}

/// Serve `provider` until the run ends, on each daemon that runs in `root`. `up` hears when the
/// first one has registered it.
async fn serve(root: PathBuf, provider: Served, up: oneshot::Sender<()>) {
    let mut up = Some(up);
    loop {
        if let Err(problem) = connected(&root, &provider, &mut up).await {
            // The daemon is between two runs, or gone with its case.
            let _ = problem;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn connected(
    root: &Path,
    provider: &Served,
    up: &mut Option<oneshot::Sender<()>>,
) -> Result<(), HarnessError> {
    let module = provider.lock().unwrap().module().to_owned();
    let mut stream = route::connect(&root.join("runtime/subc-connection.json")).await?;
    let hello = json!({"manifest": {
            "module_id": module, "module_version": "0.1.0", "protocol_ver": 2,
            "provides": [{"role": "tool_provider", "tools": [], "identity_scope": [],
                "concurrency": "module_managed", "emits_push": false, "sub_supervises": false}],
            "capabilities": {"provides": ["step-transform-provider/v2"], "requires": [],
                "must_never_reach": []}},
        "protocol_ver": 2});
    route::send(&mut stream, FrameType::Hello, 0, 0, 1, hello)
        .await
        .map_err(|e| error(e.message))?;
    let ack = read_frame(&mut stream).await.map_err(error)?;
    let ack = ack.ok_or_else(|| error("the daemon closed the connection"))?;
    if ack.header.ty != FrameType::HelloAck {
        let refusal = String::from_utf8_lossy(&ack.body).into_owned();
        eprintln!("KIT_STEP_HOOKS {module} refused: {refusal}");
        return Err(error(refusal));
    }
    if let Some(up) = up.take() {
        let _ = up.send(());
    }
    while let Some(request) = read_frame(&mut stream).await.map_err(error)? {
        let (ty, answer) = match request.header.ty {
            FrameType::Ping => (FrameType::Pong, Value::Null),
            FrameType::Request => answer(&provider.lock().unwrap().clone(), &request.body),
            _ => continue,
        };
        let header = &request.header;
        route::send(
            &mut stream,
            ty,
            header.channel,
            header.epoch,
            header.corr,
            answer,
        )
        .await
        .map_err(|e| error(e.message))?;
    }
    Ok(())
}

fn answer(provider: &ScriptedHookProvider, body: &[u8]) -> (FrameType, Value) {
    let body: Value = serde_json::from_slice(body).unwrap_or_default();
    let answer = match (body["op"].as_str(), body["method"].as_str()) {
        (Some("route.bind"), _) => json!({"op": "route.bind"}),
        (Some("health.check"), _) => json!({"status": "ok", "reason": null, "metrics": {}}),
        (_, Some("transform.declare")) => json!({"result": provider.declaration()}),
        (_, Some("transform.hook")) => match provider.receive(body["params"].clone()) {
            PostToolReply::Answer(answer) => json!({"result": answer}),
            PostToolReply::Refused(refusal) => return (FrameType::Error, refusal),
            // The kit's providers of these cases never hold an answer.
            _ => json!({}),
        },
        // One of them can be the session's compaction provider. It takes the session on and
        // never gives a view, so every request goes out with the whole history.
        (_, Some("compaction.setup")) => json!({"answer": "ready"}),
        (_, Some("compaction.notice")) => json!({"answer": "received"}),
        (_, Some("compaction.ride")) => json!({"answer": "nothing"}),
        _ => json!({}),
    };
    (FrameType::Response, answer)
}

/// Keep every outcome that the runner in `root` records, as long as the process lives.
fn watch(root: &Path, outcomes: &Outcomes) {
    use rusqlite::{Connection, OpenFlags};
    let path = root.join("data/cortexkit/thalamus-harness/store.db");
    let read = |store: &Connection| -> rusqlite::Result<()> {
        let mut calls = store.prepare_cached(
            "SELECT c.session_ref,c.tool_call_id,c.outcome,r.lines_omitted,r.bytes_omitted \
             FROM harness_runner_tool_call c LEFT JOIN harness_runner_tool_result r \
             ON r.session_ref=c.session_ref AND r.call_key=c.call_key \
             WHERE c.outcome IS NOT NULL",
        )?;
        let calls = calls.query_map([], |row| {
            let cut: (Option<u32>, Option<u32>) = (row.get(3)?, row.get(4)?);
            let cut = cut.0.zip(cut.1);
            let cut = cut.map(|(lines, bytes)| ResultCut::new(lines as usize, bytes as usize));
            Ok(((row.get(0)?, row.get(1)?), (row.get(2)?, cut)))
        })?;
        for call in calls {
            let (call, outcome) = call?;
            outcomes.lock().unwrap().insert(call, outcome);
        }
        Ok(())
    };
    let mut store = None;
    loop {
        if store.is_none() {
            store = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).ok();
        }
        if store.as_ref().is_some_and(|store| read(store).is_err()) {
            store = None;
        }
        std::thread::sleep(Duration::from_millis(3));
    }
}

impl StepHooks {
    /// The result that the runner stored for the call `tool_call_id` of the session that the
    /// kit calls `session`.
    pub fn stored_result(
        &self,
        session: &str,
        host: Host,
        tool_call_id: &str,
    ) -> Result<Option<StoredToolResult>, HarnessError> {
        let call = (
            native::session_ref_for_host(session, host)?,
            tool_call_id.to_owned(),
        );
        let outcomes = self.outcomes.lock().unwrap();
        let Some((outcome, cut)) = outcomes.get(&call) else {
            return Ok(None);
        };
        let outcome: Value = serde_json::from_str(outcome).map_err(error)?;
        let result = &outcome["result"];
        let parts = result["content"].as_array().cloned().unwrap_or_default();
        let texts: Vec<&str> = parts.iter().filter_map(|p| p["text"].as_str()).collect();
        let failed = outcome["outcome"] != "completed";
        let text = if failed {
            outcome["message"].as_str().unwrap_or_default().to_owned()
        } else {
            texts.join("\n")
        };
        let mut stored = StoredToolResult::new(text);
        stored.cut = *cut;
        stored.is_error = failed || result["isError"] == true;
        let code = if failed {
            &outcome["code"]
        } else {
            &result["errorCode"]
        };
        stored.error_code = code.as_str().map(str::to_owned);
        stored.images = parts.iter().filter(|part| part["type"] == "image").count();
        stored.structured_content = result.get("structuredContent").cloned();
        Ok(Some(stored))
    }
}
