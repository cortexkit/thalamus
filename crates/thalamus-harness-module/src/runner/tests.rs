//! Per-op tests of the `llm-runner/v1` surface against an in-memory private host.
use crate as hm;
#[path = "tests_admission.rs"]
mod admission;
#[path = "tests_app_readers.rs"]
mod app_readers;
#[path = "tests_attachments.rs"]
mod attachments;
#[path = "tests_body_reads.rs"]
mod body_reads;
#[path = "tests_compaction.rs"]
pub(crate) mod compaction_tests;
#[path = "tests_035.rs"]
mod contract_035;
#[path = "tests_036.rs"]
mod contract_036;
#[path = "tests_042.rs"]
mod contract_042;
#[path = "tests_crash.rs"]
mod crash_points;
#[path = "tests_entry_authority.rs"]
mod entry_authority;
#[path = "../../tests/support/runner_fakes.rs"]
pub(crate) mod fakes;
#[path = "tests_lifecycle.rs"]
mod lifecycle;
#[path = "tests_lineage.rs"]
mod lineage;
#[cfg(all(feature = "runner-crash-hooks", unix))]
#[path = "tests_native_hold.rs"]
mod native_hold;
#[path = "tests_parking_safety.rs"]
mod parking_safety;
#[path = "fixtures/pi/contract_tests.rs"]
mod pi_fixtures;
#[path = "tests_plan_notes.rs"]
mod plan_notes_tests;
#[path = "tests_recovery.rs"]
mod recovery;
#[path = "tests_registry.rs"]
mod registry;
#[path = "tests_retention.rs"]
mod retention_tests;
#[path = "tests_run_limits.rs"]
mod run_limits;
#[path = "tests_send_status.rs"]
mod send_status;
#[path = "tests_session_change.rs"]
mod session_change_tests;
#[cfg(all(feature = "runner-crash-hooks", target_os = "linux"))]
#[path = "tests_steer.rs"]
mod steer_races;
#[path = "tests_step_cost.rs"]
mod step_cost_wiring;
#[path = "tests_step_events.rs"]
mod step_events;
#[path = "tests_subscribe.rs"]
mod subscribe;
#[path = "tests_tool_gate.rs"]
mod tool_gate;
#[path = "tests_tool_result.rs"]
mod tool_result_sends;
#[path = "tests_undo.rs"]
mod undo;
#[path = "tests_030.rs"]
mod upgrade;
#[path = "tests_usage.rs"]
mod usage_and_tool_calls;
#[path = "tests_user_commands.rs"]
mod user_commands;
#[path = "tests_window_events.rs"]
mod window_events;

use super::*;
#[path = "tests_billing.rs"]
mod billing;
use fakes::*;
use sha2::Digest;
use std::sync::atomic::{AtomicU64, Ordering};
use subc_protocol::scope::ScopeKind;

pub(super) struct Fixture {
    observed_windows: Mutex<BTreeMap<String, Vec<Value>>>,
    rendered_results: Mutex<std::collections::BTreeSet<String>>,
    pub _dir: tempfile::TempDir,
    pub runner: Arc<Runner>,
    pub host: Arc<FakeHost>,
    pub provider: Arc<FakeProvider>,
    pub clock: Arc<AtomicU64>,
    pub store: Arc<cortexkit_store::SqliteStore>,
    pub ledger: crate::management::SharedLedger,
}

pub(super) fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let runner = runner_on(&store, &ledger, &host, &provider, &clock);
    *host.files.lock().unwrap() = Some(Arc::new(super::store::uploads::PromptFiles(store.clone())));
    Fixture {
        observed_windows: Mutex::new(BTreeMap::new()),
        rendered_results: Mutex::new(Default::default()),
        _dir: dir,
        runner,
        host,
        provider,
        clock,
        store,
        ledger,
    }
}

fn runner_on(
    store: &Arc<cortexkit_store::SqliteStore>,
    ledger: &crate::management::SharedLedger,
    host: &Arc<FakeHost>,
    provider: &Arc<FakeProvider>,
    clock: &Arc<AtomicU64>,
) -> Arc<Runner> {
    let tick = clock.clone();
    let runner = Runner::with_clock(
        store.clone().clone(),
        crate::high_water::test_handle(&store.clone()),
        ledger.clone(),
        host.clone(),
        Some(Arc::new(ProviderHandle(provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    // Production always attaches compaction state (`wire::start_compaction`): it keeps
    // each session's history-version floor and is erased with the session.
    super::test_providers::attach_to_runner(
        &runner,
        store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    runner
}

/// The limits the plugin applies to the next model step, as the window state tells it:
/// the output cap, and whether the step is the run's last allowed one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepLimits {
    pub max_output_tokens: Option<u64>,
    pub final_step: bool,
}

impl Fixture {
    pub async fn observe(&self, session_ref: &str) {
        if !self.batch_for(session_ref, vec![]).await {
            self.runner.observe(session_ref).await;
        }
    }
    pub async fn step_limits(&self, session_ref: &str) -> Result<StepLimits, &'static str> {
        self.batch_for(session_ref, vec![]).await;
        let (_, state) = self.runner.window_state(session_ref, None)?;
        let limits = &state.fields["limits"];
        if limits["max_steps"]
            .as_u64()
            .is_some_and(|max| limits["completed_steps"].as_u64().unwrap_or(0) >= max)
        {
            let session = self.runner.session(session_ref).unwrap().unwrap();
            if let Some(host) = session.host {
                host::Host::interrupt(self.host.as_ref(), &session.key, &host.id)
                    .await
                    .unwrap();
            }
            return Err("max_steps");
        }
        Ok(StepLimits {
            max_output_tokens: state.fields["limits"]["max_output_tokens"].as_u64(),
            final_step: state.fields["limits"]["final_step"] == true,
        })
    }
    pub async fn batch(&self, steps: Vec<crate::bridge::shim_v4::Step>) {
        self.batch_for(&owner().session_ref().unwrap(), steps).await;
    }
    pub async fn batch_for(
        &self,
        session_ref: &str,
        mut steps: Vec<crate::bridge::shim_v4::Step>,
    ) -> bool {
        use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
        let Ok(Some(session)) = self.runner.session(session_ref) else {
            return false;
        };
        if self
            .runner
            .store
            .snapshot(session_ref, |tx| tx.window_session_is_legacy())
            .unwrap()
        {
            return false;
        }
        let Some(host) = &session.host else {
            return false;
        };
        let mut rows = self
            .host
            .sessions
            .lock()
            .unwrap()
            .get(&host.id.0)
            .map(|s| s.rows.clone())
            .unwrap_or_default();
        if let Some((marker_at, marker)) = rows
            .iter()
            .enumerate()
            .rev()
            .filter_map(|(at, raw)| {
                serde_json::from_str::<Value>(raw)
                    .ok()
                    .map(|value| (at, value))
            })
            .find(|(_, value)| {
                crate::compaction::opencode::marker(value) && value["info"]["summary"] != true
            })
        {
            let summary = rows.get(marker_at + 1).cloned();
            let tail = marker["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .find_map(|part| part["tail_start_id"].as_str());
            let from = tail
                .and_then(|mid| {
                    rows.iter().position(|raw| {
                        serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == mid
                    })
                })
                .unwrap_or(marker_at + 2);
            let retained: Vec<_> = rows
                .iter()
                .skip(from)
                .filter(|raw| {
                    let value: Value = serde_json::from_str(raw).unwrap();
                    !crate::compaction::opencode::marker(&value) && value["info"]["summary"] != true
                })
                .cloned()
                .collect();
            rows = std::iter::once(marker.to_string())
                .chain(summary)
                .chain(retained)
                .collect();
        }
        // The fixture owns the host array, just as the plugin does. Explicitly
        // report rewritten finished history rather than adding a host-list reader
        // to the runner under test.
        let crash_edits = self
            .runner
            .store
            .snapshot(session_ref, |tx| tx.crash_edits())
            .unwrap();
        let visible = super::recovery::visible_rows(
            &crash_edits,
            rows.iter()
                .map(|raw| serde_json::value::RawValue::from_string(raw.clone()).unwrap())
                .collect(),
        );
        let finished: Vec<Value> = visible
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw.get()).unwrap())
            .take_while(|row| {
                row["info"]["role"] != "assistant" || row["info"]["time"]["completed"].is_number()
            })
            .filter(|row| {
                !crate::compaction::opencode::marker(row)
                    && row["info"]["summary"] != true
                    && (row["info"]["role"] != "user"
                        || row["parts"]
                            .as_array()
                            .is_some_and(|parts| !parts.is_empty()))
            })
            .collect();
        let previous = self
            .observed_windows
            .lock()
            .unwrap()
            .insert(session_ref.into(), finished.clone())
            .unwrap_or_default();
        let previous: Vec<Value> = super::recovery::visible_rows(
            &crash_edits,
            previous
                .iter()
                .map(|row| serde_json::value::RawValue::from_string(row.to_string()).unwrap())
                .collect(),
        )
        .into_iter()
        .map(|raw| serde_json::from_str(raw.get()).unwrap())
        .collect();
        let known: std::collections::BTreeSet<_> = previous
            .iter()
            .filter_map(|row| row["info"]["id"].as_str())
            .collect();
        let surviving: Vec<_> = finished
            .iter()
            .filter(|row| {
                row["info"]["id"]
                    .as_str()
                    .is_some_and(|mid| known.contains(mid))
            })
            .collect();
        let changed = previous.len() > surviving.len()
            || previous.iter().zip(&surviving).any(|(before, row)| {
                before["info"]["id"] != row["info"]["id"] || before["parts"] != row["parts"]
            });
        if changed {
            let result = self
                .runner
                .batch(
                    session_ref,
                    Batch {
                        lineage: session.lineage,
                        base: None,
                        messages: vec![],
                        steps,
                        refusal: None,
                        resync: Some(json!({"reason":"fixture_rewrite","messages":rows.iter().map(|raw| serde_json::from_str::<Value>(raw).unwrap()).take_while(|row| row["info"]["role"] != "assistant" || row["info"]["time"]["completed"].is_number()).collect::<Vec<_>>()})),
                    },
                )
                .await;
            if result.is_ok() {
                return true;
            }
            return false;
        }
        let live = rows
            .iter()
            .rev()
            .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
            .find(|message| {
                message["info"]["role"] == "assistant"
                    && !message["info"]["time"]["completed"].is_number()
            });
        if let Some(live) = live {
            steps.push(crate::bridge::shim_v4::Step {
                live: Some(live),
                ..Default::default()
            });
        }
        let messages: Vec<_> = rows
            .into_iter()
            .take_while(|raw| {
                let message: Value = serde_json::from_str(raw).unwrap();
                message["info"]["role"] != "assistant"
                    || message["info"]["time"]["completed"].is_number()
            })
            .filter_map(|raw| {
                let message: Value = serde_json::from_str(&raw).unwrap();
                if message["info"]["role"] == "assistant"
                    && !message["info"]["time"]["completed"].is_number()
                {
                    return None;
                }
                if !message["parts"]
                    .as_array()
                    .is_some_and(|parts| !parts.is_empty())
                    && message["info"]["role"] == "user"
                {
                    return None;
                }
                if crate::compaction::opencode::marker(&message) {
                    return None;
                }
                if self
                    .runner
                    .store
                    .snapshot(session_ref, |tx| {
                        tx.message_assignment(message["info"]["id"].as_str().unwrap_or_default())
                    })
                    .ok()
                    .flatten()
                    .is_some()
                {
                    return None;
                }
                Some(Message {
                    live: false,
                    point_read: false,
                    mid: message["info"]["id"].as_str().unwrap_or_default().into(),
                    digest: store::transcript::digest(&message),
                    edit: None,
                    message,
                    tags: vec![],
                    tag_rendered: None,
                })
            })
            .collect();
        if messages.is_empty() && steps.is_empty() {
            return false;
        }
        let _ = self
            .runner
            .batch(
                session_ref,
                Batch {
                    lineage: session.lineage,
                    base: None,
                    messages,
                    steps,
                    refusal: None,
                    resync: None,
                },
            )
            .await;
        true
    }
    pub fn history(&self) -> Vec<String> {
        let session_ref = owner().session_ref().unwrap();
        self.store.with_conn(|conn| {
            let mut query = conn.prepare("SELECT raw FROM harness_runner_entry e JOIN harness_runner_session s USING(session_ref) WHERE e.session_ref=?1 AND e.lineage=json_extract(s.record,'$.lineage') ORDER BY ordinal")?;
            let rows = query.query_map([session_ref], |r| r.get(0))?.collect();
            rows
        }).unwrap()
    }

    pub fn all_history(&self) -> Vec<String> {
        self.store
            .with_conn(|conn| {
                let mut query =
                    conn.prepare("SELECT raw FROM harness_runner_entry WHERE session_ref=?1")?;
                let rows = query
                    .query_map([owner().session_ref().unwrap()], |r| r.get(0))?
                    .collect();
                rows
            })
            .unwrap()
    }
    pub fn step_message_ids(&self) -> Vec<String> {
        self.host.session(|s| {
            s.rows
                .iter()
                .filter_map(|row| {
                    serde_json::from_str::<Value>(row).ok()?["info"]["id"]
                        .as_str()
                        .map(str::to_owned)
                })
                .collect()
        })
    }

    /// Confirm ordered steers against the fake host's current input message IDs.
    pub async fn confirm_step(&self) {
        self.model_input(None).await;
    }
    pub async fn confirm_input(&self, ids: &[String]) {
        self.model_input(Some(ids.to_vec())).await;
    }
    async fn model_input(&self, ids: Option<Vec<String>>) {
        use crate::bridge::shim_v4::{AppliedLanding, Step};
        let shown = self.rendered_results.lock().unwrap().clone();
        let available: Vec<String> = self.host.session(|session| {
            session
                .rows
                .iter()
                .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter_map(|value| super::tool_result::carrier(&value).map(|(mid, _, _)| mid))
                .collect()
        });
        self.rendered_results.lock().unwrap().extend(available);
        self.batch(vec![]).await;
        let session_ref = owner().session_ref().unwrap();
        if self
            .runner
            .store
            .read(&session_ref, |tx| tx.live_sends::<SendRecord>())
            .unwrap()
            .is_empty()
        {
            return;
        }
        let (_, state) = self.runner.window_state(&session_ref, None).unwrap();
        if ["pending_landings", "pending_steers"]
            .into_iter()
            .all(|key| state.fields[key].as_array().is_none_or(Vec::is_empty))
        {
            return;
        }
        // Tag numbers belong to the compaction provider's plan now; a landing renders
        // without one in these tests.
        let render_tags = false;
        let highest = 0;
        let pending = state
            .fields
            .get("pending_landings")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let steers = state
            .fields
            .get("pending_steers")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let staged: Vec<String> = pending
            .iter()
            .chain(&steers)
            .filter_map(|p| p["id"].as_str().map(str::to_owned))
            .collect();
        self.batch(vec![Step {
            staged,
            ..Step::default()
        }])
        .await;
        let ids = ids.unwrap_or_else(|| self.step_message_ids());
        let carrier = self.host.session(|s| {
            s.rows
                .iter()
                .rev()
                .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
                .find(|v| {
                    ids.iter().any(|id| v["info"]["id"] == *id)
                        && v["info"]["id"]
                            .as_str()
                            .is_some_and(|mid| !shown.contains(mid))
                        && super::tool_result::carrier(v).is_some()
                })
        });
        let passed = if carrier.is_none() {
            pending
                .iter()
                .filter(|p| p["fallback"] == true)
                .map(|p| p["id"].as_str().unwrap().to_owned())
                .collect()
        } else {
            vec![]
        };
        let landings = carrier
            .into_iter()
            .flat_map(|carrier| {
                let (mid, part, call_key) = super::tool_result::carrier(&carrier).unwrap();
                pending.iter().enumerate().map(move |(index, p)| {
                    let tag = render_tags.then_some(highest + index as u64 + 1);
                    AppliedLanding {
                        id: p["id"].as_str().unwrap().into(),
                        slot: p["slot"].as_str().unwrap().into(),
                        mid: mid.clone(),
                        part,
                        call_key: call_key.clone(),
                        tag,
                        rendered_sha256: format!(
                            "{:x}",
                            sha2::Sha256::digest(
                                format!(
                                    "\n\n{}{}",
                                    tag.map(|n| format!("§{n}§ ")).unwrap_or_default(),
                                    p["text"].as_str().unwrap()
                                )
                                .as_bytes()
                            )
                        ),
                    }
                })
            })
            .collect();
        let steers = steers
            .iter()
            .filter(|p| ids.iter().any(|id| p["mid"] == *id))
            .map(|p| p["id"].as_str().unwrap().into())
            .collect();
        let through = self.host.session(|s| {
            s.rows
                .iter()
                .rev()
                .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
                .find(|v| {
                    ids.iter().any(|id| v["info"]["id"] == *id)
                        && (v["info"]["role"] == "user"
                            || v["info"]["time"]["completed"].is_number())
                })
                .and_then(|v| v["info"]["id"].as_str().map(str::to_owned))
        });
        self.batch(vec![Step {
            included_through_mid: through,
            landings,
            steers,
            passed,
            ..Step::default()
        }])
        .await;
    }

    /// The same store, ledger and host under a new runner, as after a module restart.
    pub fn restart(&mut self) {
        self.runner = runner_on(
            &self.store,
            &self.ledger,
            &self.host,
            &self.provider,
            &self.clock,
        );
    }
    pub async fn call(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        if let Ok(session_ref) = binding.session_ref() {
            if let Some(session) = self
                .runner
                .session(&session_ref)
                .ok()
                .flatten()
                .filter(|s| s.owner.admits(binding) && s.expired_at.is_none())
            {
                let may_observe = if method == "send.status" {
                    false
                } else if method == "session.send" {
                    params.as_object().is_some_and(|object| {
                        super::run_params::check_follow(object, &session.frozen).is_ok()
                            && super::run_params::parse(object).is_ok_and(|limits| {
                                super::run_params::check_support(
                                    &limits,
                                    Some(&session.frozen),
                                    host::Host::run_limit_support(self.host.as_ref()),
                                )
                                .is_ok()
                            })
                    })
                } else {
                    true
                };
                if may_observe {
                    self.batch_for(&session_ref, vec![]).await;
                }
            }
        }
        let body = json!({"method": method, "params": params}).to_string();
        let dispatch = self.runner.dispatch(binding, body.as_bytes());
        tokio::pin!(dispatch);
        let result = if method == "session.retract" {
            let session_ref = binding.session_ref().unwrap();
            let mut changes = self.runner.store.changes(&session_ref);
            tokio::select! {
                result = &mut dispatch => result,
                _ = changes.changed() => {
                    // A watch consumer withdraws a previously offered landing
                    // before the management request can answer it as retracted.
                    if let Ok((_, state)) = self.runner.window_state(&session_ref,None) {
                        let withdrawn = state.fields["withdrawals"].as_array().into_iter().flatten().filter_map(|offer|offer["id"].as_str().map(str::to_owned)).collect();
                        self.batch_for(&session_ref, vec![crate::bridge::shim_v4::Step { withdrawn, ..Default::default() }]).await;
                    }
                    dispatch.await
                }
            }
        } else if method == "session.send" && binding.session_ref().is_ok() {
            // A connected plugin stages a steer's watch offer while the send that made
            // it waits for the steer's row, so emulate that alongside the send. Both run
            // in this one task: staging waiting for the session lock must not stop the
            // send from being polled.
            let session_ref = binding.session_ref().unwrap();
            let mut changes = self.runner.store.changes(&session_ref);
            let done = tokio::sync::Notify::new();
            let send = async {
                let result = (&mut dispatch).await;
                done.notify_one();
                result
            };
            let stage = async {
                let mut staged = std::collections::BTreeSet::new();
                loop {
                    tokio::select! {
                        changed = changes.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            Box::pin(self.stage_new_offers(&session_ref, &mut staged)).await;
                        }
                        _ = done.notified() => return,
                    }
                }
            };
            tokio::join!(Box::pin(send), Box::pin(stage)).0
        } else {
            dispatch.await
        };
        let reply = result.map(|text| serde_json::from_str(&text).unwrap());
        if method == "session.send" && reply.is_ok() {
            if let Ok(session_ref) = binding.session_ref() {
                // A connected plugin stages watch offers independently of model
                // requests. Emulate that acknowledgement, not a step receipt.
                if let Ok((_, state)) = self.runner.window_state(&session_ref, None) {
                    let staged = ["pending_steers"]
                        .into_iter()
                        .flat_map(|key| state.fields[key].as_array().into_iter().flatten())
                        .filter_map(|offer| offer["id"].as_str().map(str::to_owned))
                        .collect();
                    self.batch_for(
                        &session_ref,
                        vec![crate::bridge::shim_v4::Step {
                            staged,
                            ..Default::default()
                        }],
                    )
                    .await;
                }
                self.batch_for(&session_ref, vec![]).await;
            }
        }
        reply
    }
    /// Stage the window's steer offers not staged yet, as the plugin does when the
    /// runner's watch offers them.
    async fn stage_new_offers(
        &self,
        session_ref: &str,
        staged: &mut std::collections::BTreeSet<String>,
    ) {
        let Ok((_, state)) = self.runner.window_state(session_ref, None) else {
            return;
        };
        let fresh: Vec<String> = state.fields["pending_steers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|offer| offer["id"].as_str().map(str::to_owned))
            .filter(|id| !staged.contains(id))
            .collect();
        if fresh.is_empty() {
            return;
        }
        staged.extend(fresh.iter().cloned());
        self.batch_for(
            session_ref,
            vec![crate::bridge::shim_v4::Step {
                staged: fresh,
                ..Default::default()
            }],
        )
        .await;
    }
    pub fn sessions_written(&self) -> i64 {
        self.store
            .with_conn(|c| c.query_row("SELECT (SELECT count(*) FROM harness_runner_session) + (SELECT count(*) FROM harness_runner_send) + (SELECT count(*) FROM harness_runner_run) + (SELECT count(*) FROM harness_runner_event)", [], |r| r.get(0)))
            .unwrap()
    }
}

fn principal(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

pub(super) fn binding_as(module: &str) -> Binding {
    let mut binding = Binding {
        identity: BindIdentity::new("opencode", "s1"),
        principal: Some(principal(module)),
        stamp: Some(ScopeStamp::new(
            principal("prefrontal-core"),
            "agent-scope",
            1,
            ScopeKind::Worker,
        )),
        role_versions: None,
    };
    binding.set_folder("/tmp/project");
    binding
}
pub(super) fn owner() -> Binding {
    binding_as("prefrontal-core")
}
fn stranger() -> Binding {
    let mut binding = binding_as("magic-context");
    binding.stamp = None;
    binding
}

fn send(prompt: &str, send_id: &str) -> Value {
    json!({"prompt": prompt, "send_id": send_id, "model": {"provider": "anthropic", "model": "claude-opus-5"}})
}

#[test]
fn describe_declares_exactly_the_served_groups_and_the_delete_extension() {
    let value = describe();
    let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
        serde_json::from_value(value.clone()).unwrap();
    cortexkit_role_llm_runner::describe::check_describe(&value)
        .expect("describe fails the consumer check");
    assert_eq!(decoded.capabilities, GROUPS);
    assert_eq!(
        decoded.delivery_order_modes,
        Some(vec![
            "tool_result".into(),
            "steer".into(),
            "idle_start".into()
        ])
    );
    // llm-runner 0.8 removed the `tags` group, and this build calls no compaction
    // provider, so it declares neither (a plan naming one is refused at admission).
    assert!(!decoded.declares("compaction") && !decoded.declares("tags"));
    assert!(decoded.declares("structured_output"));
    assert!(decoded.declares("session_change"));
    assert!(decoded.declares("call_identity"));
    assert!(decoded.declares("step_events"));
    assert_eq!(
        decoded.step_events,
        Some(cortexkit_role_llm_runner::step_events::StepEvents::new(
            "per_completed_step",
            "harness"
        ))
    );
    for absent in ["input_token_cap", "model_view", "dispatch_attribution"] {
        assert!(!decoded.declares(absent), "{absent} declared");
    }
    assert_eq!(
        decoded.session_capabilities_from.as_deref(),
        Some("admission")
    );
    assert_eq!(decoded.steer_receipt(), "confirm");
    assert_eq!(value["extensions"], json!(["harness.host_start"]));
    assert_eq!(value["step_hooks"], json!(["pre_user"]));
    // Every op listed is one this module answers, and every op a declared group needs
    // is listed.
    for (group, ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        if decoded.declares(group) {
            for op in *ops {
                assert!(OPS.contains(op), "{group} needs {op}");
            }
        }
    }
}

#[tokio::test]
async fn first_send_admits_the_session_and_answers_with_the_baseline_hint() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", json!({"prompt": "hello", "send_id": "a", "model": {"provider": "anthropic", "model": "claude-opus-5", "variant": "max"}, "system": "Be brief."}))
        .await
        .unwrap();
    assert_eq!(reply["state"], "active", "{reply}");
    assert!(reply["run_id"].as_str().is_some());
    assert_eq!(
        reply["baseline"],
        json!({"items": [], "tool_names": [], "accepted_generation": 0, "applied_generation": 0, "rungs": {"tools": ["on_prefix_rebuild", "on_system_rebuild", "on_history_rebuild", "immediately"], "system_text": ["on_prefix_rebuild", "on_system_rebuild", "on_history_rebuild", "immediately"]}})
    );
    let launch = f.host.launches.lock().unwrap()[0].clone();
    assert_eq!(launch.model, Some(model()));
    assert_eq!(launch.variant.as_deref(), Some("max"));
    assert_eq!(launch.bootstrap.system.as_deref(), Some("Be brief."));
    assert_eq!(launch.project_root, "/tmp/project");
    // The baseline answers the owner afterwards with the same facts.
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["state"], "ready");
    assert_eq!(baseline["baseline"], reply["baseline"]);
}

/// The owner's binding with core's authorized stamp naming `agent` for the session's scope.
fn owner_naming(agent: &str) -> Binding {
    let mut binding = owner();
    let stamp = binding.stamp.take().unwrap();
    binding.stamp = Some(stamp.with_owner_authorized(true).with_attributes(
        subc_protocol::scope::ScopeAttributes::new().with_agent_id(Some(agent.into())),
    ));
    binding
}

/// A relaunch after a restart or a plan change has no route stamp, so the agent its
/// published events name must be recorded at admission. A session admitted before that
/// learns it from the next send carrying core's authorized stamp.
#[tokio::test]
async fn the_admitting_stamp_s_agent_is_recorded_for_relaunches() {
    let f = fixture();
    let binding = owner_naming("agent-a");
    f.call(&binding, "session.send", send("hello", "a"))
        .await
        .unwrap();
    assert_eq!(
        f.host.launches.lock().unwrap()[0].agent.as_deref(),
        Some("agent-a")
    );
    let session_ref = binding.session_ref().unwrap();
    let mut record = f.runner.session(&session_ref).unwrap().unwrap();
    assert_eq!(record.launch.agent.as_deref(), Some("agent-a"));

    // A session stored before the agent was recorded.
    record.launch.agent = None;
    f.runner
        .store
        .write(&session_ref, |tx| tx.put_session(&record, 1))
        .unwrap();
    // A send whose stamp names no authorized agent records none.
    f.call(&owner(), "session.send", send("again", "b"))
        .await
        .unwrap();
    let record = f.runner.session(&session_ref).unwrap().unwrap();
    assert_eq!(record.launch.agent, None);
    f.call(&binding, "session.send", send("third", "c"))
        .await
        .unwrap();
    let record = f.runner.session(&session_ref).unwrap().unwrap();
    assert_eq!(record.launch.agent.as_deref(), Some("agent-a"));
}

#[tokio::test]
async fn send_id_replays_the_same_send_and_refuses_another_payload_without_writing() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let again = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    assert_eq!(first["run_id"], again["run_id"]);
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "a replay launched again"
    );
    let before = f.sessions_written();
    let error = f
        .call(&owner(), "session.send", send("other", "a"))
        .await
        .expect_err("a reused send_id with another prompt was accepted");
    assert_eq!(error.code, "send_id_reuse");
    assert_eq!(error.detail, Some(json!({"field": "prompt"})));
    let mut steer = send("hello", "a");
    steer["delivery"] = json!("steer");
    let error = f.call(&owner(), "session.send", steer).await.unwrap_err();
    assert_eq!(error.detail, Some(json!({"field": "delivery"})));
    assert_eq!(f.sessions_written(), before, "a refused send wrote");
}

/// A host refuses a prompt naming a provider it doesn't load only after the send was
/// admitted, and the run then waits on a turn that never starts. So admission refuses
/// that send by name, writing nothing and launching no host.
#[tokio::test]
async fn a_send_naming_a_provider_the_host_does_not_load_is_refused() {
    let f = fixture();
    f.host
        .unserved_providers
        .lock()
        .unwrap()
        .push("google".into());
    let mut historian = send("summarize", "a");
    historian["model"] = json!({"provider": "google", "model": "antigravity-claude-sonnet-5-5"});
    let error = f
        .call(&owner(), "session.send", historian)
        .await
        .expect_err("a send naming an unloaded provider was admitted");
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.detail,
        Some(json!({"field": "model", "provider": "google"}))
    );
    assert_eq!(f.sessions_written(), 0, "a refused send wrote");
    assert!(f.host.launches.lock().unwrap().is_empty());
    f.call(&owner(), "session.send", send("summarize", "b"))
        .await
        .expect("a provider the host loads is admitted");
}

/// OpenCode refuses a prompt naming a model it doesn't know before any model step: it
/// stores the user message, writes no answer and reports only a session error. The run
/// ends at once as `error` with that error, not after the 5-minute idle backstop.
#[tokio::test]
async fn a_prompt_the_host_refused_before_any_step_ends_its_run_with_the_host_error() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    let only = f.host.only();
    let user = {
        let mut sessions = f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&only).unwrap();
        session.busy = false;
        session
            .rows
            .iter()
            .rev()
            .find_map(|row| {
                let row: Value = serde_json::from_str(row).ok()?;
                (row["info"]["role"] == "user")
                    .then(|| row["info"]["id"].as_str().unwrap().to_owned())
            })
            .expect("the prompt's user message is stored")
    };
    let run = || {
        f.runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| {
                tx.run::<RunRecord>(&run_id)
            })
            .unwrap()
            .unwrap()
    };
    // Idle with no answer and nothing refused: the run still waits.
    f.runner.sweep().await;
    assert_eq!(run().state, "active");
    *f.host.refused.lock().unwrap() = Some((
        user,
        json!({"name":"ProviderModelNotFoundError","data":{"message":"Model not found: probe/no-such-model."}}),
    ));
    f.runner.sweep().await;
    let ended = run();
    assert_eq!(ended.state, "error");
    assert!(
        json!(ended.error)
            .to_string()
            .contains("Model not found: probe/no-such-model."),
        "{:?}",
        ended.error
    );
    assert_eq!(ended.end_detail, None, "it ended by the idle backstop");
}

#[tokio::test]
async fn only_an_attested_owner_sends_and_reads_the_baseline() {
    let f = fixture();
    let mut direct = owner();
    direct.principal = Some(Principal::Direct);
    let error = f
        .call(&direct, "session.send", send("hello", "a"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "scope_owner_mismatch");
    assert_eq!(f.sessions_written(), 0);
    // Only the scope's owner starts a session under it (llm-runner 0.8.2): a module
    // carrying core's scope is refused, and core's own send starts it.
    let error = f
        .call(&binding_as("broca"), "session.send", send("hello", "a"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "scope_owner_mismatch");
    assert_eq!(f.sessions_written(), 0);
    let starter = owner();
    f.call(&starter, "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.call(&starter, "session.baseline", json!({}))
        .await
        .unwrap();
    let before = f.sessions_written();
    for (method, params) in [
        ("session.send", send("intruder", "b")),
        ("session.baseline", json!({})),
        ("session.retract", json!({"submission_id": "a"})),
        ("run.cancel", json!({"run_id": "x"})),
    ] {
        let Err(error) = f.call(&stranger(), method, params).await else {
            panic!("a stranger's request was accepted: {method}");
        };
        assert_eq!(error.code, "scope_owner_mismatch", "{method}");
    }
    assert_eq!(f.sessions_written(), before, "a stranger's request wrote");
    // The scope stamp's owner is admitted even on a route that carries no stamp.
    let mut scope_owner = binding_as("prefrontal-core");
    scope_owner.stamp = None;
    f.call(&scope_owner, "session.baseline", json!({}))
        .await
        .unwrap();
}

#[tokio::test]
async fn unhonoured_per_send_fields_are_refused_by_name_and_write_nothing() {
    let f = fixture();
    for field in super::send::REFUSED_FIELDS {
        let mut params = send("hello", "a");
        params[*field] = json!({});
        let error = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.detail),
            ("invalid_params", Some(json!({"field": field})))
        );
    }
    let mut params = send("hello", "a");
    params["delivery"] = json!("later");
    assert_eq!(
        f.call(&owner(), "session.send", params)
            .await
            .unwrap_err()
            .detail,
        Some(json!({"field": "delivery"}))
    );
    assert_eq!(f.sessions_written(), 0);
    assert!(f.host.launches.lock().unwrap().is_empty());
}

/// A member this runner neither accepts nor names as refused, such as another runner's
/// own param, is refused naming it and writes nothing, instead of being dropped.
#[tokio::test]
async fn an_unknown_send_member_is_refused_by_name_and_writes_nothing() {
    let f = fixture();
    for field in ["warm_cache_for", "temperature"] {
        let mut params = send("hello", "a");
        params[field] = json!(1);
        let error = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.detail),
            ("invalid_params", Some(json!({"field": field})))
        );
    }
    assert_eq!(f.sessions_written(), 0);
    assert!(f.host.launches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn steer_joins_the_running_turn_and_is_confirmed_from_host_history() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut steer = send("also this", "b");
    steer["delivery"] = json!("steer");
    let reply = f.call(&owner(), "session.send", steer).await.unwrap();
    assert_eq!(reply["run_id"], first["run_id"]);
    assert_eq!(reply["state"], "active");
    assert_eq!(reply["delivered"]["as"], "step");
    assert!(reply["delivered"]["ref"]
        .as_str()
        .unwrap()
        .starts_with("msg_"));
    f.host.answer(&f.host.only(), "done", None);
    let status = f
        .call(&owner(), "run.status", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed");
    assert_eq!(status["undelivered_steers"], json!([]));
    assert_eq!(status["final_step_finish_reason"], "stop");
}

#[tokio::test]
async fn a_queued_send_waits_for_the_turn_and_can_be_retracted_before_it_starts() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let queued = f
        .call(&owner(), "session.send", send("next", "b"))
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    assert!(queued["submission_id"].is_string());
    let retracted = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id": queued["submission_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(retracted, "retracted");
    assert_eq!(
        f.call(
            &owner(),
            "session.retract",
            json!({"submission_id": queued["submission_id"]})
        )
        .await
        .unwrap(),
        "not_pending"
    );
    let error = f
        .call(&owner(), "session.send", send("next", "b"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "send_retracted");
    // A send that will run: queued behind the turn, it starts when the turn ends.
    let queued = f
        .call(&owner(), "session.send", send("then", "c"))
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    f.host.answer(&f.host.only(), "first done", None);
    let after = f
        .call(&owner(), "session.send", send("then", "c"))
        .await
        .unwrap();
    assert_eq!(after["state"], "active", "{after}");
    assert_ne!(after["run_id"], first["run_id"]);
    assert_eq!(
        after["delivered"],
        json!({"as": "turn", "ref": after["run_id"]})
    );
    assert_eq!(
        f.call(
            &owner(),
            "session.retract",
            json!({"submission_id": queued["submission_id"]})
        )
        .await
        .unwrap(),
        "already_started"
    );
    let status = f
        .call(&owner(), "run.status", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed");
}

/// When a turn ends and the send queued behind it starts the next run in the same pass,
/// the event log ends the first run before it delivers the send or starts the next run.
/// A subscriber that follows one busy flag must end up busy with the new run.
#[tokio::test]
async fn a_run_ends_in_the_event_log_before_the_queued_send_starts_the_next() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let queued = f
        .call(&owner(), "session.send", send("then", "b"))
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    f.host.answer(&f.host.only(), "first done", None);
    let next = f
        .call(&owner(), "session.send", send("then", "b"))
        .await
        .unwrap();
    assert_eq!(next["state"], "active", "{next}");
    let key = owner().session_ref().unwrap();
    let log: Vec<Value> = f
        .runner
        .store
        .events_after(&key, None, 1000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .filter(|event| {
            matches!(
                event["event"].as_str(),
                Some("run_started" | "run_ended" | "delivered")
            )
        })
        .collect();
    let at = |kind: &str, run: &Value| {
        log.iter()
            .position(|event| {
                event["event"] == kind && (event["run_id"] == *run || event["ref"] == *run)
            })
            .unwrap_or_else(|| panic!("no {kind} for {run}: {log:?}"))
    };
    let ended = at("run_ended", &first["run_id"]);
    assert!(ended < at("delivered", &next["run_id"]), "{log:?}");
    assert!(ended < at("run_started", &next["run_id"]), "{log:?}");
    let mut busy = false;
    for event in &log {
        match event["event"].as_str() {
            Some("run_started") => busy = true,
            Some("run_ended") => busy = false,
            _ => {}
        }
    }
    assert!(busy, "a one-flag follower ends idle: {log:?}");
}

#[tokio::test]
async fn interrupt_cancels_the_running_turn_and_starts_the_new_message() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut interrupt = send("stop and do this", "b");
    interrupt["delivery"] = json!("interrupt");
    let reply = f.call(&owner(), "session.send", interrupt).await.unwrap();
    assert_eq!(reply["state"], "active", "{reply}");
    let status = f
        .call(&owner(), "run.status", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "cancelled");
    assert_eq!(f.host.session(|s| s.interrupts), 1);
}

#[tokio::test]
async fn run_cancel_acks_an_active_run_and_ends_it_cancelled() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    assert_eq!(
        f.call(&owner(), "run.cancel", json!({"run_id": first["run_id"]}))
            .await
            .unwrap(),
        "ack"
    );
    let result = f
        .call(&owner(), "run.result", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "cancelled");
    assert_eq!(
        f.call(&owner(), "run.cancel", json!({"run_id": first["run_id"]}))
            .await
            .unwrap(),
        "not_active"
    );
    assert_eq!(
        f.call(&owner(), "run.cancel", json!({"run_id": "nope"}))
            .await
            .unwrap(),
        "not_active"
    );
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id": "nope"}))
            .await
            .unwrap(),
        json!({"state": "unknown"})
    );
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id": "nope"}))
            .await
            .unwrap_err()
            .code,
        "unknown_run"
    );
}

#[tokio::test]
async fn reads_page_host_rows_verbatim_with_their_envelope_and_run_attribution() {
    let f = fixture();
    // A session with no record still names the history a first page would bind to,
    // the same on its page and its head.
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    let identity = json!({
        "history_version": head["history_version"],
        "incarnation": head["incarnation"],
    });
    assert_eq!(head, identity);
    assert!(
        head["incarnation"].as_str().is_some_and(|i| !i.is_empty()),
        "{head}"
    );
    assert_eq!(
        page,
        json!({"messages": [], "history_version": identity["history_version"], "incarnation": identity["incarnation"]})
    );
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", Some("call_1"));
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    let rows = f.host.session(|s| s.rows.clone());
    for (index, message) in messages.iter().enumerate() {
        // Numbering starts at 1.
        assert_eq!(message["ordinal"], index + 1);
        assert_eq!(
            message["message"].to_string(),
            rows[index],
            "body was re-rendered"
        );
        assert_eq!(message["run"]["run_id"], first["run_id"]);
    }
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["run"]["final"], true);
    assert_eq!(messages[0]["run"]["final"], false);
    let native: Value = serde_json::from_str(&rows[1]).unwrap();
    assert_eq!(
        messages[1]["tool_calls"],
        json!([{"tool_call_id": "call_1", "call_key": native["parts"][1]["id"], "indeterminate": false}])
    );
    assert!(page.get("next_from_ordinal").is_none());
    assert!(page["head"]["wal_seq"].is_u64());
    // Range, after-message, byte cap and the refusals.
    let range = f
        .call(&owner(), "session.read", json!({"from_ordinal": 2}))
        .await
        .unwrap();
    assert_eq!(range["messages"].as_array().unwrap().len(), 1);
    let small = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 0, "max_bytes": 1}),
        )
        .await
        .unwrap();
    assert_eq!(
        small["messages"].as_array().unwrap().len(),
        1,
        "one oversized message comes alone"
    );
    assert_eq!(small["next_from_ordinal"], 2);
    let mid = messages[0]["mid"].clone();
    let version = page["history_version"].clone();
    let after = f
        .call(
            &owner(),
            "session.read",
            json!({"after_mid": mid, "history_version": version}),
        )
        .await
        .unwrap();
    assert_eq!(after["messages"][0]["ordinal"], 2);
    for (params, code) in [
        (
            json!({"after_mid": "msg_none", "history_version": version}),
            "unknown_mid",
        ),
        (
            json!({"from_ordinal": 0, "history_version": 999}),
            "history_changed",
        ),
        (json!({"after_mid": mid}), "invalid_params"),
        (json!({"form_ordinal": 1}), "invalid_params"),
    ] {
        assert_eq!(
            f.call(&owner(), "session.read", params.clone())
                .await
                .unwrap_err()
                .code,
            code,
            "{params}"
        );
    }
    // `model_view` is not declared, so the model view is refused, never served.
    let Err(error) = f
        .call(&owner(), "session.read", json!({"view": "model"}))
        .await
    else {
        panic!("the undeclared model view was served");
    };
    assert_eq!(error.detail, Some(json!({"field": "view"})));
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["history_version"], page["history_version"]);
    assert_eq!(head["incarnation"], page["incarnation"]);
    assert_eq!(head["last_ordinal"], 2);
    assert_eq!(
        head["last_run_state"],
        json!({"run_id": first["run_id"], "state": "completed"})
    );
    let result = f
        .call(&owner(), "run.result", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(
        result["final_message"],
        json!({"ordinal": 2, "mid": messages[1]["mid"], "text": "done"})
    );
}

#[tokio::test]
async fn subscribe_replays_from_start_and_a_cursor_survives_a_module_restart() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut from_start = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let events = f.runner.poll(&mut from_start).unwrap();
    assert_eq!(events[0]["runner_event"], "admitted");
    assert!(events.iter().all(|e| e["kind"] == "control"));
    let head = events.last().unwrap()["cursor"].clone();
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    assert!(f.runner.poll(&mut live).unwrap().is_empty());
    f.restart();
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let mut resumed = f
        .runner
        .subscribe(&owner(), &json!({"from": head}))
        .await
        .unwrap();
    let after = f.runner.poll(&mut resumed).unwrap();
    assert!(
        !after.is_empty(),
        "a cursor from before the restart lost its continuation"
    );
    let first_after = &after[0]["cursor"];
    assert!(
        (
            first_after["wal_seq"].as_u64(),
            first_after["sub_index"].as_u64()
        ) > (head["wal_seq"].as_u64(), head["sub_index"].as_u64()),
        "the stream repeated an event"
    );
    assert!(after.iter().any(|e| e["event"]["type"] == "run_finished"));
    // A `from` that is no cursor at all is malformed.
    for from in [json!("sometime"), json!({"wal": 1}), json!(3), json!([])] {
        let refused = f
            .runner
            .subscribe(&owner(), &json!({"from": from}))
            .await
            .map(|_| ())
            .unwrap_err();
        assert_eq!(refused.code, "invalid_params", "{from}");
        assert_eq!(refused.detail.unwrap()["field"], "from", "{from}");
    }
    // A well-formed cursor the runner doesn't hold: past the session's newest event,
    // naming no event of this session, or issued under another store epoch (a restore
    // changes the epoch, so every cursor from before it is refused).
    let mut past = head.clone();
    past["wal_seq"] = json!(999_999);
    let mut between = head.clone();
    between["sub_index"] = json!(head["sub_index"].as_u64().unwrap() + 1_000);
    let mut restored = head.clone();
    restored["epoch"] = json!("an-epoch-before-a-restore");
    for from in [past, between, restored] {
        assert_eq!(
            f.runner
                .subscribe(&owner(), &json!({"from": from}))
                .await
                .map(|_| ())
                .unwrap_err()
                .code,
            "cursor_expired",
            "{from}"
        );
    }
}

/// A cursor one session handed out is refused by another as a cursor the runner doesn't
/// hold, even where its position falls inside the other session's range of events.
#[tokio::test]
async fn a_cursor_from_another_session_is_one_the_runner_does_not_hold() {
    let f = fixture();
    let mut other = owner();
    other.identity = BindIdentity::new("opencode", "s2");
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut source = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let foreign = f.runner.poll(&mut source).unwrap()[0]["cursor"].clone();
    f.call(&other, "session.send", send("hello", "b"))
        .await
        .unwrap();
    // The other session's own events come after the foreign cursor's position.
    f.call(&owner(), "session.send", send("again", "c"))
        .await
        .unwrap();
    let refused = f
        .runner
        .subscribe(&other, &json!({"from": foreign}))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(refused.code, "cursor_expired");
    // The session that issued it still resumes from it.
    assert!(f
        .runner
        .subscribe(&owner(), &json!({"from": foreign}))
        .await
        .is_ok());
}

#[tokio::test]
async fn a_restarted_module_relaunches_the_same_native_session() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let native_before = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id;
    forget_hosts(&f.host);
    f.restart();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 2);
    let launches = f.host.launches.lock().unwrap().clone();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].native_id, Some(native_before));
    assert!(
        launches[1].native_id.is_some(),
        "the relaunch did not resume the native session"
    );
    assert_ne!(launches[0].open_id, launches[1].open_id);
}

#[tokio::test]
async fn retention_is_lower_only_and_an_expired_lineage_reads_expired_then_restarts_fresh() {
    let f = fixture();
    let mut first = send("hello", "a");
    first["retention"] = json!(60);
    f.call(&owner(), "session.send", first).await.unwrap();
    let mut longer = send("more", "b");
    longer["retention"] = json!(120);
    assert_eq!(
        f.call(&owner(), "session.send", longer)
            .await
            .unwrap_err()
            .detail,
        Some(json!({"field": "retention"}))
    );
    let mut zero = send("more", "b");
    zero["retention"] = json!(0);
    assert_eq!(
        f.call(&owner(), "session.send", zero)
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let (old_version, old_incarnation) =
        (page["history_version"].clone(), page["incarnation"].clone());
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    f.clock.fetch_add(61_000, Ordering::SeqCst);
    let error = f
        .call(&owner(), "session.read", json!({}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "expired");
    assert!(error.detail.unwrap()["expired_at_ms"].is_u64());
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id": "x"}))
            .await
            .unwrap_err()
            .code,
        "expired"
    );
    f.runner.sweep().await;
    assert!(
        f.host.sessions.lock().unwrap().values().all(|s| s.deleted),
        "expired history was kept"
    );
    let fresh = f
        .call(&owner(), "session.send", send("again", "c"))
        .await
        .unwrap();
    assert_eq!(fresh["state"], "active");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    // The fresh record is a new incarnation, and its history version starts above
    // every version the expired one served, so no app keeps its stale numbers.
    assert_ne!(page["incarnation"], old_incarnation);
    assert!(
        page["history_version"].as_u64() > old_version.as_u64(),
        "{page}"
    );
    assert_eq!(
        page["messages"].as_array().unwrap().len(),
        1,
        "the fresh lineage replayed expired content"
    );
    let error = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 0, "history_version": old_version}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "history_changed");
}

/// Every expiry retires its session, not only the first: the first retirement installs
/// the triggers that refuse writes to a retired lineage, and a second session's expiry
/// still scrubs its sends and retires (a journaled replay runs the same erase on open).
#[tokio::test]
async fn a_second_session_expires_after_the_first_installed_the_retirement_fences() {
    let f = fixture();
    let mut other = owner();
    other.identity = BindIdentity::new("opencode", "s2");
    other.set_folder("/tmp/project");
    for (binding, id) in [(&owner(), "a"), (&other, "b")] {
        let mut first = send("hello", id);
        first["retention"] = json!(60);
        f.call(binding, "session.send", first).await.unwrap();
        f.host.answer(&f.host.only(), "done", None);
        f.call(binding, "session.head", json!({})).await.unwrap();
    }
    f.clock.fetch_add(61_000, Ordering::SeqCst);
    f.runner.sweep().await;
    for binding in [&owner(), &other] {
        let error = f
            .call(binding, "session.read", json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "expired");
        let key = binding.session_ref().unwrap();
        let tombstoned: bool = f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1)",
                    [&key],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert!(tombstoned, "session {key} was not retired");
    }
}

pub(super) fn worker_plan() -> Value {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn a_plan_is_fetched_from_its_providers_and_frozen() {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "Use AFT tools.".into());
    let mut params = send("hello", "a");
    params["plan"] = worker_plan();
    let reply = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    let baseline = &reply["baseline"];
    assert_eq!(
        baseline["composition_digest"],
        worker_plan()["composition_digest"]
    );
    assert_eq!(
        baseline["tool_names"],
        json!([
            "bash",
            "edit",
            "read",
            "ask",
            "browser_use",
            "computer_use",
            "knowhow",
            "sidekick"
        ])
    );
    let launch = f.host.launches.lock().unwrap()[0].clone();
    assert_eq!(
        launch.bootstrap.system.as_deref(),
        Some("You are a mason.\n\nUse AFT tools.")
    );
    assert_eq!(
        launch
            .selections
            .iter()
            .map(|s| s.module_id.clone())
            .collect::<Vec<_>>(),
        ["aft", "prefrontal-core"]
    );
    // An identical later plan is a no-op; another one is drift.
    let mut repeat = send("more", "b");
    repeat["plan"] = worker_plan();
    f.call(&owner(), "session.send", repeat).await.unwrap();
    let mut drifted = send("more", "c");
    drifted["plan"] = worker_plan();
    drifted["plan"]["tool_items"][0]["params"]["scope"] = json!("read");
    let error = f.call(&owner(), "session.send", drifted).await.unwrap_err();
    assert_eq!(error.code, "plan_drift");
    assert_eq!(
        error.detail.as_ref().unwrap()["frozen"],
        baseline_identity(&worker_plan())
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
}

fn baseline_identity(plan: &Value) -> Value {
    json!(super::plan::identity(plan.as_object().unwrap()).unwrap())
}

#[tokio::test]
async fn plan_admission_refusals_write_nothing() {
    // Each case: how it breaks the fixture or the send, then the refusal it must get.
    type Case = (Box<dyn Fn(&Fixture, &mut Value)>, &'static str, Value);
    let cases: Vec<Case> = vec![
        (
            Box::new(|_, p| {
                p["plan"]["compaction_item"] =
                    json!({"provider": "magic-context", "preset": "worker", "params": {}})
            }),
            "invalid_params",
            json!({"field": "plan.compaction_item"}),
        ),
        (
            Box::new(|_, p| {
                p["plan"]["step_transform_items"] = json!([{"provider": "magic-context"}])
            }),
            "invalid_params",
            // An item without its frozen subscriptions is malformed.
            json!({"field": "plan.step_transform_items[0]"}),
        ),
        // No runner here declares `sender_attribution`, so a sender asking for the relay
        // header is refused by the member's indexed name, never admitted without it.
        (
            Box::new(|_, p| {
                p["plan"]["senders"] = json!([
                    {"module": "magic-context"},
                    {"module": "occipital", "idle_start": true, "attribution": "header"}
                ])
            }),
            "invalid_params",
            json!({"field": "plan.senders[1].attribution"}),
        ),
        (
            Box::new(|_, p| p["plan"]["composition_digest"] = json!("0".repeat(64))),
            "invalid_params",
            json!({"field": "plan.composition_digest"}),
        ),
        (
            Box::new(|_, p| p["system"] = json!("x")),
            "invalid_params",
            json!({"field": "system"}),
        ),
        (
            Box::new(|f, _| {
                f.provider.down.lock().unwrap().insert("aft".into());
            }),
            "fetch_unavailable",
            json!({"provider": "aft", "reason": "timeout"}),
        ),
        (
            Box::new(|f, _| {
                f.provider.modules.lock().unwrap().remove("aft");
            }),
            "fetch_unavailable",
            json!({"provider": "aft", "reason": "unknown_module"}),
        ),
        (
            Box::new(|f, _| {
                f.provider
                    .extra
                    .lock()
                    .unwrap()
                    .insert("prefrontal-core".into(), vec![("read".into(), vec![])]);
            }),
            "tool_name_collision",
            json!({"name": "read", "providers": ["aft", "prefrontal-core"]}),
        ),
        (
            Box::new(|f, _| {
                f.provider
                    .extra
                    .lock()
                    .unwrap()
                    .insert("aft".into(), vec![("write".into(), vec![])]);
            }),
            "plan_stale",
            json!({"differences": [{"kind": "tools", "provider": "aft", "missing": [], "unexpected": ["write"]}]}),
        ),
        // OpenCode checks `write` and `apply_patch` under the `edit` permission, so a plan
        // with either and no `edit` would lose them to the switch that keeps OpenCode's own
        // `edit` out; it is refused instead.
        (
            Box::new(|_, p| {
                p["plan"]["composition"]["providers"][0]["tools"] = json!([
                    {"name": "apply_patch", "capabilities": ["code.edit/v1"]},
                    {"name": "bash", "capabilities": ["shell.exec/v1"]},
                    {"name": "read", "capabilities": ["code.read/v1"]},
                    {"name": "write", "capabilities": ["code.edit/v1"]},
                ]);
                p["plan"]["composition_digest"] =
                    json!(cortexkit_role_tool_provider::catalog::composition_digest(
                        &p["plan"]["composition"]
                    )
                    .unwrap());
            }),
            "invalid_params",
            json!({"field": "plan.composition", "conflict": "edit_permission", "tools": ["write", "apply_patch"], "requires": "edit"}),
        ),
    ];
    for (setup, code, detail) in cases {
        let f = fixture();
        let mut params = send("hello", "a");
        params["plan"] = worker_plan();
        setup(&f, &mut params);
        let error = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.detail.clone()),
            (code, Some(detail.clone())),
            "{error:?}"
        );
        assert_eq!(
            f.sessions_written(),
            0,
            "a refused plan admission wrote: {code}"
        );
        assert!(
            f.host.launches.lock().unwrap().is_empty(),
            "{code} launched a host"
        );
    }
    // A plan needs the route's scope to fetch under.
    let f = fixture();
    let mut unscoped = owner();
    unscoped.stamp = None;
    let mut params = send("hello", "a");
    params["plan"] = worker_plan();
    let error = f.call(&unscoped, "session.send", params).await.unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "plan");
}

#[tokio::test]
async fn adopt_binds_the_owner_to_the_applied_plan_in_contract_order() {
    // Exercise the retained implementation directly until host-start plan application
    // can establish an adoptable session before any owner send.
    let f = fixture();
    let plan = worker_plan();
    // No plan applied: drift with no frozen identity.
    let error = f
        .runner
        .adopt(&owner(), &json!({"send_id": "adopt-1", "plan": plan}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "plan_drift");
    assert!(error.detail.as_ref().unwrap().get("frozen").is_none());
    let mut params = send("hello", "a");
    params["plan"] = plan.clone();
    f.call(&owner(), "session.send", params).await.unwrap();
    let reply = f
        .runner
        .adopt(&owner(), &json!({"send_id": "adopt-1", "plan": plan}))
        .await
        .unwrap();
    assert_eq!(reply["owner_bound"], true);
    assert_eq!(reply["applied_plan_digest"], baseline_identity(&plan));
    assert_eq!(reply["last_ordinal"], 1);
    f.host.answer(&f.host.only(), "done", None);
    let replay = f
        .runner
        .adopt(&owner(), &json!({"send_id": "adopt-1", "plan": plan}))
        .await
        .unwrap();
    assert_eq!(replay, reply, "a replay did not answer the original reply");
    let mut other = plan.clone();
    other["tool_items"][0]["params"]["scope"] = json!("read");
    let error = f
        .runner
        .adopt(&owner(), &json!({"send_id": "adopt-1", "plan": other}))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.detail),
        ("send_id_reuse", Some(json!({"field": "plan"})))
    );
    let error = f
        .runner
        .adopt(&owner(), &json!({"send_id": "adopt-2", "plan": other}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "plan_drift");
    let error = f
        .runner
        .adopt(&stranger(), &json!({"send_id": "adopt-1", "plan": plan}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "scope_owner_mismatch");
    assert_eq!(
        f.runner
            .adopt(
                &owner(),
                &json!({"send_id": "adopt-3", "plan": plan, "session": "x"})
            )
            .await
            .unwrap_err()
            .detail,
        Some(json!({"field": "session"}))
    );
}

/// Wait up to `seconds` for `run_id` to reach a terminal state, reading it the way a
/// consumer does.
pub(super) async fn settle(
    runner: &Runner,
    binding: &Binding,
    run_id: &Value,
    seconds: u64,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(seconds);
    loop {
        let body = json!({"method": "run.status", "params": {"run_id": run_id}}).to_string();
        let status: Value =
            serde_json::from_str(&runner.dispatch(binding, body.as_bytes()).await.unwrap())
                .unwrap();
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {run_id} did not end: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake model, no quota"]
async fn real_opencode1_llm_runner_session() {
    use std::io::BufRead;
    let executable = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE_BIN")
            .expect("set THALAMUS_OPENCODE_BIN to OpenCode 1.18.35"),
    );
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut model = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode/mock_provider.py"))
        .current_dir(repo.join("probes/opencode"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut line = String::new();
    std::io::BufReader::new(model.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port: u16 = line
        .trim()
        .parse()
        .expect("the fake model did not publish its port");
    let _model = Kill(model);
    let root = crate::tests::scratch::scratch("real-opencode1-llm-runner");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable,
        plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        hosts: Default::default(),
    };
    let health = Arc::new(crate::health::Health::default());
    let manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            config,
            root.clone(),
            ledger.clone(),
            health.clone(),
            Some(store.clone()),
        )
        .unwrap(),
    );
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    let step_publisher = crate::session_events::Publisher::open(store.clone(), &health).unwrap();
    runner.set_step_publisher(step_publisher.clone());
    runner
        .enable_billing(&root, Some(billing::covered_transport()))
        .unwrap();
    manager.set_runner(&runner);
    let _watcher = runner.spawn_watcher();
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "real-session");
    binding.set_folder(&project);
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
        }
    };
    let model = json!({"provider": "probe", "model": "probe"});
    // A send can come back `pending`, carrying a submission id and no run id, while the
    // host is still starting. A consumer learns the run by replaying the same send,
    // which answers its current state and names the run once it has started.
    let run_of = |params: Value| async move {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            let reply = call("session.send", params.clone())
                .await
                .unwrap_or_else(|refusal| panic!("send refused: {refusal:?}"));
            assert!(
                matches!(
                    reply["state"].as_str(),
                    Some("active" | "pending" | "finished")
                ),
                "{reply}"
            );
            if !reply["run_id"].is_null() {
                return reply;
            }
            assert_eq!(reply["state"], "pending", "{reply}");
            assert!(
                tokio::time::Instant::now() < deadline,
                "the send never started a run: {reply}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    };
    call(
        "session.send",
        json!({"prompt": "Say hello.", "send_id": "real-1", "model": model}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("admission refused: {refusal:?}; {:?}", health.report()));
    let first = run_of(json!({"prompt": "Say hello.", "send_id": "real-1", "model": model})).await;
    let published: Value =
        serde_json::from_slice(&std::fs::read(root.join("opencode-sessions/roots.json")).unwrap())
            .unwrap();
    let published_path = std::path::PathBuf::from(published["roots"][0]["path"].as_str().unwrap());
    assert!(
        published_path.starts_with(root.join("opencode-sessions")),
        "{published}"
    );
    assert!(published_path.join("opencode.db").is_file(), "{published}");
    assert_eq!(published["roots"][0]["state"], "active");
    assert_eq!(published["roots"][0]["owner_principal"], "prefrontal-core");
    assert!(first["baseline"].is_object());
    let run = first["run_id"].clone();
    call("session.send", json!({"prompt": "Also say goodbye.", "send_id": "real-2", "delivery": "steer", "model": model}))
        .await
        .unwrap();
    let steer = run_of(json!({"prompt": "Also say goodbye.", "send_id": "real-2", "delivery": "steer", "model": model})).await;
    let status = settle(&runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["undelivered_steers"].is_array(), "{status}");
    if steer["run_id"] != run {
        let status = settle(&runner, &binding, &steer["run_id"], 120).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let replay = call("session.send", json!({"prompt": "Also say goodbye.", "send_id": "real-2", "delivery": "steer", "model": model}))
        .await
        .unwrap();
    assert!(
        matches!(replay["delivered"]["as"].as_str(), Some("step" | "turn")),
        "the steer was never confirmed from host history: {replay}"
    );
    let page = call("session.read", json!({})).await.unwrap();
    let messages = page["messages"].as_array().unwrap();
    assert!(messages.len() >= 3, "{page}");
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[0]["run"]["run_id"], run);
    assert!(messages
        .iter()
        .all(|m| m["message"]["info"]["id"] == m["mid"]));
    let completed_steps = messages
        .iter()
        .filter(|message| {
            let info = &message["message"]["info"];
            message["role"] == "assistant"
                && info["summary"] != true
                && info["time"]["completed"].is_number()
        })
        .count();
    step_events::assert_native_hints(&step_publisher, runner.clone(), completed_steps).await;
    let result = call("run.result", json!({"run_id": run})).await.unwrap();
    assert_eq!(result["state"], "completed");
    assert!(result["final_message"]["text"].is_string(), "{result}");
    let head = call("session.head", json!({})).await.unwrap();
    assert_eq!(head["history_version"], page["history_version"]);
    assert_eq!(head["incarnation"], page["incarnation"]);
    let mut stream = runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let events = runner.poll(&mut stream).unwrap();
    for kind in [
        "admitted",
        "send_accepted",
        "delivered",
        "run_started",
        "run_ended",
        "message",
    ] {
        assert!(
            events.iter().any(|e| e["runner_event"] == kind),
            "no {kind} event in {events:?}"
        );
    }
    // OpenCode 1.18.35 prompt.ts saves all user parts, emits their events, and
    // returns on noReply without entering its model loop. No receipt names this
    // externally posted input, so only the plugin's event path can ingest it.
    let reference = binding.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    let (endpoint, _, _) = manager.runner_test_endpoint(&session.key).await;
    let mut changes = runner.store.changes(&reference);
    use base64::Engine as _;
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", endpoint.password))
    );
    let posted = super::system_tests::http(
        &format!("{}/session/{}/message", endpoint.base_url, session.host.as_ref().unwrap().native_id.0),
        Some(&auth), "POST",
        json!({"noReply":true,"parts":[{"type":"text","text":"unattributed native noReply input"}]}),
    ).await;
    let mid = posted["info"]["id"].as_str().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            if runner
                .store
                .snapshot(&reference, |tx| tx.message_assignment(mid))
                .unwrap()
                .is_some()
            {
                break;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("noReply input was not ingested from its events");
    let page = call("session.read", json!({})).await.unwrap();
    let input = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap();
    assert!(input.get("run").is_none(), "{input}");
    assert_eq!(
        input["message"]["parts"][0]["text"],
        "unattributed native noReply input"
    );
    assert_eq!(runner.erase(&binding).await.unwrap(), json!({"ok": true}));
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A real manager and V1 runner over the fake OpenCode 1 host, which here also records
/// every prompt body it receives: the send's model variant must reach OpenCode as the
/// prompt's `variant`, beside its model, on every send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_send_model_variant_reaches_every_opencode_prompt() {
    let root = crate::tests::scratch::scratch("runner-variant");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let executable = root.join("opencode");
    let fake = include_str!("../../../thalamus-harness-opencode/src/host/fake_opencode.py");
    let recorder = format!(
        "            message = body[\"messageID\"]\n            with open({:?}, \"a\") as log:\n                log.write(json.dumps(body) + \"\\n\")",
        root.join("prompts.jsonl").display().to_string()
    );
    assert!(
        fake.contains("            message = body[\"messageID\"]"),
        "the fake host changed shape"
    );
    // As in the manager's own fake-host tests, the session answer names the project the
    // host was asked to open, which the manager checks before admitting it.
    let fake = fake
        .replace("            message = body[\"messageID\"]", &recorder)
        .replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        );
    crate::tests::executable_fixture::write_fixture_executable(&executable, &fake, || {});
    std::fs::write(
        root.join("options.json"),
        json!({"bridge": true}).to_string(),
    )
    .unwrap();
    let plugin = root.join("plugin.mjs");
    std::fs::write(&plugin, "export default async function() { return {} }").unwrap();
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let config = crate::opencode::Config {
        allowed_roots: vec![root.clone()],
        session_events: false,
        executable,
        plugin,
        providers: json!({}),
        native_tools: Default::default(),
        hosts: Default::default(),
    };
    let manager = Arc::new(
        crate::opencode::Manager::new(
            config,
            root.clone(),
            ledger.clone(),
            Arc::new(crate::health::Health::default()),
        )
        .unwrap(),
    );
    let runner = Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new("opencode", "variant-session");
    binding.set_folder(&project);
    let model = json!({"provider": "anthropic", "model": "claude-opus-5", "variant": "max"});
    let body = json!({"method": "session.send", "params": {"prompt": "first", "send_id": "v1", "model": model}}).to_string();
    runner.dispatch(&binding, body.as_bytes()).await.unwrap();
    let body = json!({"method": "session.send", "params": {"prompt": "second", "send_id": "v2", "delivery": "steer"}}).to_string();
    runner.dispatch(&binding, body.as_bytes()).await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    let prompts = loop {
        let prompts: Vec<Value> = std::fs::read_to_string(root.join("prompts.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        if prompts.len() >= 2 {
            break prompts;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "prompts never reached the host: {prompts:?}"
        );
        runner.sweep().await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    for prompt in &prompts {
        assert_eq!(
            prompt["variant"], "max",
            "a prompt lost the send's variant: {prompt}"
        );
        assert_eq!(
            prompt["model"],
            json!({"providerID": "anthropic", "modelID": "claude-opus-5"})
        );
    }
    manager.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(start_paused = true)]
async fn an_idle_subscription_reads_nothing_until_an_event_commits() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut subscription = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let runner = f.runner.clone();
    let waiting = tokio::spawn(async move { runner.next_events(&mut subscription).await.unwrap() });
    // Let the subscription make its first read and settle on the signal.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let settled = f.runner.event_reads();
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    let idle = f.runner.event_reads() - settled;
    assert_eq!(
        idle, 0,
        "an idle subscription read the event log while it waited: {idle} reads in 60 s"
    );
    assert!(!waiting.is_finished());
    // An append wakes it at once, with no time passing, and it reads exactly once.
    let started = tokio::time::Instant::now();
    f.call(&owner(), "session.send", send("next", "b"))
        .await
        .unwrap();
    let events = waiting.await.unwrap();
    assert_eq!(
        tokio::time::Instant::now(),
        started,
        "the event waited for a timer"
    );
    assert_eq!(events[0]["runner_event"], "send_accepted", "{events:?}");
    assert_eq!(
        f.runner.event_reads() - settled,
        1,
        "the woken subscription read more than once"
    );
}

/// A delivery request with `id`, for the currentness and wake checks below.
fn ledger_request(
    id: &str,
    caller: thalamus_harness::ledger::DeliveryCaller,
) -> thalamus_harness::ledger::DeliveryRequest {
    use thalamus_harness::contract::*;
    thalamus_harness::ledger::DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: SessionId("session".into()),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::SystemNotice,
        text: "<system_notice provider=\"aft\">{}</system_notice>".into(),
        template: None,
        caller,
        hold_limit: None,
        model: None,
    }
}

#[test]
fn runner_deliveries_and_provider_notices_are_current_and_nothing_else_is() {
    use thalamus_harness::{contract::*, ledger::*};
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let mut ledger = ledger.lock().unwrap();
    let notice = ledger_request(
        "aft:session:bash_completed:task",
        DeliveryCaller::Provider {
            provider: ProviderId("aft".into()),
            delivery_id: "bash_completed:task".into(),
            scope: ScopeId("scope".into()),
        },
    );
    ledger
        .record_provider_call(
            &ProviderId("aft".into()),
            &notice.session,
            &ScopeId("scope".into()),
        )
        .unwrap();
    ledger.accept(notice.clone(), Timestamp(10)).unwrap();
    ledger
        .accept(
            ledger_request("issued-elsewhere", DeliveryCaller::Core),
            Timestamp(10),
        )
        .unwrap();
    // The runner's own id is current whether or not the ledger holds it yet.
    assert!(still_current(
        &ledger,
        &DeliveryId("llmr:session:run:1".into())
    ));
    assert!(still_current(&ledger, &notice.delivery_id));
    // A delivery neither the runner nor a provider made has no one to vouch for it.
    assert!(!still_current(
        &ledger,
        &DeliveryId("issued-elsewhere".into())
    ));
    assert!(!still_current(
        &ledger,
        &DeliveryId("never-recorded".into())
    ));
}

#[tokio::test(start_paused = true)]
async fn only_an_outcome_of_a_runner_delivery_wakes_the_runner() {
    use thalamus_harness::{contract::*, ledger::*};
    let f = fixture();
    let woken = || async {
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            f.runner.wake.notified(),
        )
        .await
        .is_ok()
    };
    let landed = || ReceiptState::Landed {
        via: LandedVia::Native,
        evidence: LandedEvidence::HostHistory {
            message_id: MessageId("row".into()),
        },
    };
    let (mine, other) = (DeliveryId("llmr:mine".into()), DeliveryId("other".into()));
    {
        let mut ledger = f.ledger.lock().unwrap();
        ledger
            .accept(ledger_request(&mine.0, DeliveryCaller::Core), Timestamp(1))
            .unwrap();
        ledger
            .accept(ledger_request(&other.0, DeliveryCaller::Core), Timestamp(1))
            .unwrap();
        // A handoff is not an outcome, and another delivery's outcome is not the runner's.
        ledger
            .transition(&mine, ReceiptState::HandedToHost, Timestamp(2))
            .unwrap();
        ledger
            .transition(&other, ReceiptState::HandedToHost, Timestamp(2))
            .unwrap();
        ledger.transition(&other, landed(), Timestamp(3)).unwrap();
    }
    assert!(
        !woken().await,
        "a change the runner does not follow woke it"
    );
    f.ledger
        .lock()
        .unwrap()
        .transition(&mine, landed(), Timestamp(4))
        .unwrap();
    assert!(
        woken().await,
        "the runner delivery's outcome did not wake the runner"
    );
}

/// The window between the ledger recording a delivery's outcome and the runner recording
/// it: the module stops in between, so nothing wakes the next runner for that change.
/// The next runner's watcher still finds it, because its sweep reads the receipt of
/// every outstanding send from the ledger.
/// Publish the host's delayed native writes in their allocated message order. The
/// runner, not this fixture, must confirm them from an exact read or a pushed batch.
pub(super) fn publish_first_delivery(f: &Fixture) {
    let host = f.host.only();
    let mut hosts = f.host.sessions.lock().unwrap();
    let session = hosts.get_mut(&host).unwrap();
    session
        .rows
        .splice(0..0, std::mem::take(&mut session.pending_user_rows));
}

#[tokio::test(start_paused = true)]
async fn an_outcome_recorded_just_before_a_restart_is_picked_up_by_the_next_runner() {
    use thalamus_harness::{contract::*, ledger::*};
    let mut f = fixture();
    // The host takes the prompt but neither the handoff nor history confirms it yet.
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let id: String = f
        .store
        .with_conn(|c| c.query_row("SELECT id FROM harness_delivery", [], |r| r.get(0)))
        .unwrap();
    let id = DeliveryId(id);
    let receipt = f.ledger.lock().unwrap().record(&id).unwrap().unwrap();
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
    let delivered = |events: &[Value]| events.iter().any(|e| e["runner_event"] == "delivered");
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    assert!(!delivered(&f.runner.poll(&mut stream).unwrap()));

    // The outcome is recorded, and the module stops before its runner records it.
    publish_first_delivery(&f);
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &id,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: receipt.host_metadata.unwrap().message_id,
                },
            },
            Timestamp(5),
        )
        .unwrap();
    f.restart();
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    assert!(
        !delivered(&f.runner.poll(&mut stream).unwrap()),
        "something recorded the outcome before the next runner started"
    );

    // No op and no wake: only the next runner's watcher runs.
    let _watcher = f.runner.spawn_watcher();
    let events = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut seen = Vec::new();
        loop {
            seen.extend(f.runner.next_events(&mut stream).await.unwrap());
            if delivered(&seen) {
                break seen;
            }
        }
    })
    .await
    .expect("the next runner never recorded the outcome");
    let delivered = events
        .iter()
        .find(|e| e["runner_event"] == "delivered")
        .unwrap();
    assert_eq!(delivered["as"], "turn", "{events:?}");
}

#[path = "tests_preset.rs"]
mod preset_items;

#[path = "tests_rich_ui.rs"]
mod rich_ui_stamps;

#[path = "tests_projections.rs"]
mod projections;

#[path = "tests_projection_cost.rs"]
mod projection_cost;

#[path = "tests_media.rs"]
mod media_reads;
#[path = "tests_media_refs.rs"]
mod media_refs_reads;
#[path = "tests_output_refs.rs"]
mod output_references;

/// A session's routes bind its own harness and session, the identity its compaction route
/// binds, whether or not its plan names a compaction provider.
#[tokio::test]
async fn a_sessions_bind_is_its_own_harness_and_session() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hi", "send_id": "s1"}),
    )
    .await
    .unwrap();
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let bind = session.session_bind();
    assert_eq!(
        (
            bind.identity.harness.as_str(),
            bind.identity.session.as_str()
        ),
        (session.harness.as_str(), session.session.as_str()),
        "the identity compaction_route binds"
    );
}
