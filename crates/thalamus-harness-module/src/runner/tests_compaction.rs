//! The runner hosting a compaction provider: Setup, tags, advance notices, views,
//! the step boundary, the ceiling, the native marker, lost runner state, provider
//! reads and deletion, against a scripted provider and an in-memory host.
use super::*;
use crate::bridge::shim::Edit as ShimEdit;
use crate::compaction::{
    client::{Client, Error as ClientError, Transport},
    consumer::Delivery,
    contract::{
        digest::content_digest,
        lineage::MessageRef,
        notice::{AdvanceNotice, ViewReady},
        view::{CompactionView, ViewCut, ViewRange},
    },
    publisher,
    service::{Compaction, LostFloors, Routes, StepOutcome, StepRefusal},
};
use std::sync::atomic::{AtomicBool, AtomicUsize};

/// A compaction provider written to the 0.3.1 contract's wire shapes, scripted per test.
/// (This whole file is test code; the attribute tells the shipped-slot audit so.)
#[cfg(test)]
#[derive(Default)]
pub(super) struct Mc {
    pub calls: Mutex<Vec<Value>>,
    pub setup: Mutex<Option<Value>>,
    pub views: Mutex<BTreeMap<u64, CompactionView>>,
    pub ride: Mutex<Option<Value>>,
    pub down: AtomicBool,
}
struct McTransport(Arc<Mc>);
#[async_trait::async_trait]
impl Transport for McTransport {
    async fn request(&self, body: Vec<u8>, _: std::time::Duration) -> Result<Vec<u8>, ClientError> {
        if self.0.down.load(Ordering::SeqCst) {
            return Err(ClientError::Unavailable);
        }
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.0.calls.lock().unwrap().push(body.clone());
        let params = &body["params"];
        let answer = match body["method"].as_str().unwrap() {
            "role.describe" => {
                json!({"majors":[{"version":"compaction-provider/v1","ops":crate::compaction::contract::REQUIRED_OPS}],"implementation_version":"test","capabilities":[]})
            }
            "compaction.setup" => {
                let mut answer = self.0.setup.lock().unwrap().clone().unwrap_or_else(|| {
                    json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"memory head"}]}]},"ceiling":{"at_share":0.5,"on_overflow":true,"wait_ms":2000}})
                });
                answer["request_id"] = params["request_id"].clone();
                answer
            }
            "view.get" => match self
                .0
                .views
                .lock()
                .unwrap()
                .get(&params["view_version"].as_u64().unwrap())
            {
                Some(view) => json!({"answer":"view","view":view}),
                None => json!({"answer":"refuse","code":"unknown_version","reason":"none"}),
            },
            "compaction.ride" => self
                .0
                .ride
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| json!({"answer":"nothing"})),
            _ => json!({}),
        };
        Ok(answer.to_string().into_bytes())
    }
}
struct McRoutes(Arc<Mc>);
impl Routes for McRoutes {
    fn client(&self, _provider: &str, _root: &str) -> Client {
        Client::new(Arc::new(McTransport(self.0.clone())))
    }
}

/// A bus that records published notices, and can be made unavailable.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Bus {
    pub notices: Mutex<Vec<AdvanceNotice>>,
    pub down: AtomicBool,
}
#[async_trait::async_trait]
impl publisher::Bus for Bus {
    async fn publish_advance(&self, notice: &AdvanceNotice) -> Result<(), &'static str> {
        if self.down.load(Ordering::SeqCst) {
            return Err("bus_down");
        }
        self.notices.lock().unwrap().push(notice.clone());
        Ok(())
    }
}

struct Ready {
    ready: ViewReady,
    provider: String,
    acks: AtomicUsize,
}
#[async_trait::async_trait]
impl Delivery for Ready {
    fn ready(&self) -> &ViewReady {
        &self.ready
    }
    fn provider(&self) -> &str {
        &self.provider
    }
    async fn ack(&self) -> Result<(), &'static str> {
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

pub(super) struct Hosted {
    pub f: Fixture,
    pub mc: Arc<Mc>,
    pub bus: Arc<Bus>,
}

fn attach(f: &Fixture, mc: &Arc<Mc>, bus: &Arc<Bus>) {
    let tick = f.clock.clone();
    let compaction = Compaction::open(
        f.store.clone(),
        Arc::new(McRoutes(mc.clone())),
        bus.clone(),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    f.runner.set_compaction(compaction);
}

pub(super) fn hosted() -> Hosted {
    let f = fixture();
    let mc = Arc::new(Mc::default());
    let bus = Arc::new(Bus::default());
    attach(&f, &mc, &bus);
    Hosted { f, mc, bus }
}

impl Hosted {
    pub fn restart(&mut self) {
        self.f.restart();
        attach(&self.f, &self.mc, &self.bus);
    }
    pub fn session_ref(&self) -> String {
        owner().session_ref().unwrap()
    }
    pub fn compaction(&self) -> Arc<Compaction> {
        self.f.runner.compaction().unwrap()
    }
    /// Admit a session whose plan names the provider, and answer its first turn.
    pub async fn admit(&self) -> Value {
        let mut params = send("hello there", "first");
        params["plan"] = plan();
        let reply = self.f.call(&owner(), "session.send", params).await.unwrap();
        self.f
            .host
            .answer(&self.f.host.only(), "general kenobi", Some("call_1"));
        reply
    }
    pub async fn read(&self) -> Value {
        self.f
            .call(&owner(), "session.read", json!({}))
            .await
            .unwrap()
    }
    pub async fn deliver(&self, view: &CompactionView) -> usize {
        self.mc
            .views
            .lock()
            .unwrap()
            .insert(view.view_version, view.clone());
        let ready = Ready {
            ready: ViewReady::for_view(view),
            provider: "magic-context".into(),
            acks: AtomicUsize::new(0),
        };
        self.f.runner.compaction_deliver(&ready).await;
        ready.acks.load(Ordering::SeqCst)
    }
    /// A view replacing ordinals `[0, through]` with one short summary message.
    pub async fn summary_view(&self, version: u64, through: u64, cut: bool) -> CompactionView {
        let page = self.read().await;
        let mid = page["messages"][through as usize]["mid"].as_str().unwrap();
        let view = CompactionView::new(
            self.session_ref(),
            version,
            page["lineage_id"].as_str().unwrap(),
            MessageRef {
                ordinal: through,
                mid: mid.into(),
            },
            vec![ViewRange::replace(
                0,
                through + 1,
                json!([{"info":{"role":"user"},"parts":[{"type":"text","text":format!("summary v{version}")}]}]).to_string(),
            )],
        );
        if cut {
            view.with_cut(ViewCut::new(format!("cut{version}"), through))
        } else {
            view
        }
    }
    pub async fn step(&self) -> StepOutcome {
        self.f
            .runner
            .compaction_step(&self.session_ref(), &self.f.step_message_ids())
            .await
    }
}

pub(super) fn plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] =
        json!({"provider":"magic-context","preset":"long-session","params":{"budget":3}});
    plan["render_tags"] = json!(true);
    plan
}

fn replaced_text(outcome: &StepOutcome) -> Option<String> {
    let StepOutcome::Send(rendered) = outcome else {
        return None;
    };
    rendered.edits.iter().find_map(|edit| match edit {
        ShimEdit::Replace { messages, .. } | ShimEdit::Insert { messages, .. } => {
            messages[0]["parts"][0]["text"].as_str().map(str::to_owned)
        }
        _ => None,
    })
}

#[tokio::test]
async fn setup_passes_plan_members_verbatim_once_and_is_recorded() {
    let h = hosted();
    h.admit().await;
    h.f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let calls = h.mc.calls.lock().unwrap().clone();
    let setups: Vec<_> = calls
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .collect();
    assert_eq!(setups.len(), 1, "Setup runs once per session: {calls:?}");
    let params = &setups[0]["params"];
    assert_eq!(params["harness"], "opencode");
    assert_eq!(params["session"], "s1");
    assert_eq!(params["preset"], "long-session");
    // The plan's params pass through, with the runner's own serializer declaration.
    assert_eq!(
        params["params"],
        json!({"budget":3,"serializer_profile":"opencode-aisdk"})
    );
    assert_eq!(params["composition"], plan()["composition"]);
    assert_eq!(params["model"], "anthropic/claude-opus-5");
    // role.describe is checked by name before any Setup.
    assert_eq!(calls[0]["method"], "role.describe");
}

/// The run a send started, read back.
async fn run_of(h: &Hosted, reply: &Value) -> Value {
    h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
        .await
        .unwrap()
}

fn setup_calls(h: &Hosted) -> Vec<Value> {
    h.mc.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["method"] == "compaction.setup")
        .cloned()
        .collect()
}

#[tokio::test]
async fn setup_names_the_hosts_own_model_and_refuses_when_no_model_is_known() {
    // The send names no model and the host has no default: no placeholder model is
    // ever sent; the run ends by name and the host gets no prompt.
    let h = hosted();
    let mut params = send("hello", "first");
    params.as_object_mut().unwrap().remove("model");
    params["plan"] = plan();
    let reply =
        h.f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap();
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    assert!(
        setup_calls(&h).is_empty(),
        "Setup must not be sent without a model"
    );
    assert!(h.f.host.session(|s| s.rows.is_empty()));

    // The host's configured default is the model OpenCode runs, so Setup names it.
    let h = hosted();
    *h.f.host.default_model.lock().unwrap() = Some(crate::management::OpenModel {
        provider: "probe".into(),
        id: "probe-model".into(),
    });
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    assert_ne!(run_of(&h, &reply).await["state"], "error");
    assert_eq!(setup_calls(&h)[0]["params"]["model"], "probe/probe-model");
}

#[tokio::test]
async fn a_first_send_setup_names_the_minted_lineage_its_notices_carry() {
    let h = hosted();
    h.admit().await;
    let page = h.read().await;
    let lineage = page["lineage_id"].as_str().unwrap();
    // Setup ran before anything was written, yet names the lineage the runner minted.
    assert_eq!(setup_calls(&h)[0]["params"]["lineage_id"], lineage);
    let notices = h.bus.notices.lock().unwrap().clone();
    assert_eq!(notices.first().unwrap().lineage_id, lineage);
}

#[tokio::test]
async fn setup_reports_the_window_the_host_resolved_for_the_model() {
    // A host that knows no window: Setup carries none rather than a guessed one.
    let h = hosted();
    h.admit().await;
    let params = &setup_calls(&h)[0]["params"];
    assert!(params.get("context_window").is_none(), "{params}");
    // The host's own limits for the session's model reach Setup.
    let h = hosted();
    *h.f.host.limits.lock().unwrap() = Some((12_000, Some(1_000)));
    h.admit().await;
    let params = &setup_calls(&h)[0]["params"];
    assert_eq!(params["context_window"], 12_000);
    assert_eq!(params["output_limit"], 1_000);
}

#[tokio::test]
async fn setup_checks_the_serializer_profile_echo_and_the_plans_profile() {
    // An echo naming another profile fails Setup; the matching echo is accepted.
    for (echo, fails) in [("anthropic-messages", true), ("opencode-aisdk", false)] {
        let h = hosted();
        *h.mc.setup.lock().unwrap() = Some(
            json!({"answer":"ready","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"serializer_profile":echo}),
        );
        let mut params = send("hello", "first");
        params["plan"] = plan();
        let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
        let status = run_of(&h, &reply).await;
        assert_eq!(status["state"] == "error", fails, "{echo}: {status}");
        if fails {
            assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
        }
    }
    // A plan asking for entries in another profile is refused before any Setup.
    let h = hosted();
    let mut params = send("hello", "first");
    params["plan"] = plan();
    params["plan"]["compaction_item"]["params"]["serializer_profile"] = json!("anthropic-messages");
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(run_of(&h, &reply).await["state"], "error");
    assert!(setup_calls(&h).is_empty());
}

#[tokio::test]
async fn an_unreadable_stored_entry_refuses_reads_and_steps_instead_of_standing_in() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    // A run is waiting for its model step when the bad entry arrives.
    let reply =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    // A stored entry with no message id: tags, notices and views are keyed on it. It is
    // a finished assistant row, so it is taken at once; a user row the runner did not
    // deliver waits until it is answered or the host is idle.
    h.f.host.push_raw(
        r#"{"info":{"role":"assistant","time":{"created":99,"completed":99}},"parts":[{"type":"text","text":"no id"}]}"#,
    );
    let error =
        h.f.call(&owner(), "session.read", json!({}))
            .await
            .unwrap_err();
    assert_eq!(error.code, errors::TRANSIENT, "{error:?}");
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable("transcript_unreadable")
    ));
    // The refusal is recorded with the run it stopped, so that run can end.
    assert_eq!(
        h.compaction().step_refusal(&h.session_ref()),
        Some(StepRefusal {
            run_id: reply["run_id"].as_str().unwrap().into(),
            reason: "transcript_unreadable".into(),
        })
    );
}

#[tokio::test]
async fn a_refused_model_step_ends_its_run_once_the_host_goes_idle() {
    let h = hosted();
    h.admit().await;
    let reply =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    // The shim refused the step: OpenCode records no answer and goes idle.
    h.compaction().set_step_refusal(
        &h.session_ref(),
        Some(StepRefusal {
            run_id: reply["run_id"].as_str().unwrap().into(),
            reason: "compaction_step_failed".into(),
        }),
    );
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    // The refusal is consumed: a later run does not end from it.
    assert!(h.compaction().step_refusal(&h.session_ref()).is_none());
}

#[tokio::test(start_paused = true)]
async fn a_refusal_left_from_one_run_never_ends_the_next_one() {
    let mut h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let first =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    // The module stops while run A's step holds: its `step_abandoned` record survives.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), h.step())
            .await
            .is_err()
    );
    let recorded = h.compaction().step_refusal(&h.session_ref()).unwrap();
    assert_eq!(recorded.run_id, first["run_id"].as_str().unwrap());
    h.restart();
    // Run A then finishes with an answer after all; run B starts and its host goes
    // idle before answering.
    h.f.host.answer(&h.f.host.only(), "late answer", None);
    assert_eq!(run_of(&h, &first).await["state"], "completed");
    let second =
        h.f.call(&owner(), "session.send", send("third", "third"))
            .await
            .unwrap();
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &second).await;
    assert_ne!(
        status["state"], "error",
        "run B ended from run A's refusal: {status}"
    );
    // The record belonged to a run that is no longer waiting; it is dropped.
    assert!(h.compaction().step_refusal(&h.session_ref()).is_none());
}

#[tokio::test]
async fn setup_refusal_and_outage_end_the_run_by_code_and_the_next_send_retries() {
    for (answer, code, detail) in [
        (
            Some(
                json!({"answer":"refuse","code":"provider_busy","reason":"busy","provider_code":"queue_full"}),
            ),
            "provider_busy",
            Some("queue_full"),
        ),
        (
            Some(json!({"answer":"refuse","code":"future_code","reason":"new"})),
            "future_code",
            None,
        ),
        (None, "compaction_unavailable", None),
    ] {
        let h = hosted();
        match &answer {
            Some(answer) => *h.mc.setup.lock().unwrap() = Some(answer.clone()),
            None => h.mc.down.store(true, Ordering::SeqCst),
        }
        let mut params = send("hello", "first");
        params["plan"] = plan();
        let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
        let status =
            h.f.call(&owner(), "run.status", json!({"run_id": reply["run_id"]}))
                .await
                .unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(status["error"]["provider_code"], code);
        assert_eq!(
            status["error"]["provider_detail_code"].as_str(),
            detail,
            "{status}"
        );
        // The failing provider and its reason ride beside the role code.
        assert_eq!(status["error"]["provider"], "magic-context", "{status}");
        if let Some(answer) = &answer {
            assert_eq!(status["error"]["reason"], answer["reason"]);
        }
        // No prompt reached the host.
        assert!(h.f.host.session(|s| s.rows.is_empty()));
        *h.mc.setup.lock().unwrap() = None;
        h.mc.down.store(false, Ordering::SeqCst);
        let retry =
            h.f.call(&owner(), "session.send", send("hello", "second"))
                .await
                .unwrap();
        assert_ne!(retry["state"], "error");
        assert_eq!(h.f.host.session(|s| s.rows.len()), 1);
    }
}

#[tokio::test]
async fn notice_digest_is_the_served_message_and_reads_carry_every_part_tag() {
    let h = hosted();
    h.admit().await;
    let page = h.read().await;
    let notices = h.bus.notices.lock().unwrap().clone();
    let last = notices.last().expect("a notice follows the write");
    let ordinal = last.through_ordinal as usize;
    assert_eq!(
        last.through_digest,
        content_digest(&page["messages"][ordinal]["message"]),
        "through_digest is the served message's digest"
    );
    assert_eq!(last.lineage_id, page["lineage_id"].as_str().unwrap());
    assert_eq!(
        last.message_id(),
        format!("{}:advanced:{}", h.session_ref(), last.seq)
    );
    assert!(notices.windows(2).all(|w| w[1].seq == w[0].seq + 1));
    // Every part has a row; text and finished tool output carry tags.
    let reply = &page["messages"][1];
    assert_eq!(reply["tags"][0]["part"], "0");
    assert!(reply["tags"][0]["tag"].as_str().unwrap().starts_with('§'));
    assert!(reply["tags"][1]["tag"].is_string());
    let resolved =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag": reply["tags"][0]["tag"]}),
        )
        .await
        .unwrap();
    assert_eq!(resolved["content"], "general kenobi");
    assert_eq!(resolved["ordinal"], 1);
    // Re-reads serve the same bytes and tags.
    assert_eq!(h.read().await["messages"], page["messages"]);
}

#[tokio::test]
async fn reads_keep_first_seen_message_bytes_after_host_metadata_writes() {
    let h = hosted();
    h.admit().await;
    let first = h.read().await;
    {
        // OpenCode writes summaries and usage into finished messages later.
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        for row in &mut s.rows {
            let mut value: Value = serde_json::from_str(row).unwrap();
            value["info"]["summary"] = json!({"diffs": []});
            value["info"]["tokens"] = json!({"input": 5});
            *row = value.to_string();
        }
    }
    let again = h.read().await;
    assert_eq!(again["lineage_id"], first["lineage_id"]);
    assert_eq!(again["messages"], first["messages"]);
    // A later turn writes the transcript again; the earlier entries keep their bytes.
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "ok", None);
    let later = h.read().await;
    assert_eq!(later["lineage_id"], first["lineage_id"]);
    assert_eq!(later["messages"].as_array().unwrap().len(), 4);
    assert_eq!(
        later["messages"].as_array().unwrap()[..2],
        first["messages"].as_array().unwrap()[..]
    );
}

#[tokio::test]
async fn notice_recorded_while_the_bus_is_down_is_republished_with_its_sequence() {
    let mut h = hosted();
    h.bus.down.store(true, Ordering::SeqCst);
    h.admit().await;
    h.read().await;
    assert!(h.bus.notices.lock().unwrap().is_empty());
    h.restart();
    h.bus.down.store(false, Ordering::SeqCst);
    h.f.runner.compaction_republish().await;
    let notices = h.bus.notices.lock().unwrap().clone();
    assert_eq!(notices.first().map(|n| n.seq), Some(1));
    assert_eq!(
        notices[0].message_id(),
        format!("{}:advanced:1", h.session_ref())
    );
}

#[tokio::test]
async fn fetched_view_applies_at_the_next_step_and_a_stale_one_never_replaces_it() {
    let h = hosted();
    h.admit().await;
    // Before any view the step renders Setup's initial message.
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("memory head")
    );
    let newer = h.summary_view(2, 1, false).await;
    let older = h.summary_view(1, 1, false).await;
    assert_eq!(h.deliver(&newer).await, 1);
    assert_eq!(h.deliver(&older).await, 1);
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("summary v2")
    );
    // The next write's notice acknowledges the applied view.
    h.f.call(&owner(), "session.send", send("more", "second"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "ok", None);
    h.read().await;
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last.applied_view_version, Some(2));
}

#[tokio::test]
async fn view_ready_from_another_provider_is_acknowledged_without_a_fetch() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(1, 1, false).await;
    let ready = Ready {
        ready: ViewReady::for_view(&view),
        provider: "someone-else".into(),
        acks: AtomicUsize::new(0),
    };
    h.f.runner.compaction_deliver(&ready).await;
    assert_eq!(ready.acks.load(Ordering::SeqCst), 1);
    assert!(!h
        .mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|c| c["method"] == "view.get"));
}

#[tokio::test(start_paused = true)]
async fn the_ceiling_counts_what_the_provider_measured_beyond_message_text() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(1_000), None);
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    // The step's message text is far below the ceiling (half the window), so it goes out.
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    // The provider measured that request at 900 input tokens: the system prompt and
    // tool definitions the message text leaves out.
    let native = h.f.host.session(|s| s.native.clone());
    h.f.host.push_raw(
        &json!({"info": {"id": "msg_9001", "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9001, "completed": 9001},
            "tokens": {"input": 900, "output": 2, "reasoning": 0, "cache": {"read": 0, "write": 0}}},
            "parts": [{"id": "prt_9001", "type": "text", "text": "ok"}]})
        .to_string(),
    );
    // The next request carries the same overhead: it reaches the ceiling.
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
}

#[tokio::test(start_paused = true)]
async fn a_cache_heavy_reading_counts_cached_tokens_and_a_later_empty_row_changes_nothing() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(1_000), None);
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    let native = h.f.host.session(|s| s.native.clone());
    let assistant = |id: &str, input: u64, read: u64, error: bool| {
        let mut row = json!({"info": {"id": id, "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9001, "completed": 9001},
            "tokens": {"input": input, "output": 2, "reasoning": 0, "cache": {"read": read, "write": 0}}},
            "parts": [{"id": format!("prt_{id}"), "type": "text", "text": "ok"}]});
        if error {
            row["info"]["error"] =
                json!({"name": "MessageAbortedError", "data": {"message": "aborted"}});
        }
        row.to_string()
    };
    // A prompt-cached request: OpenCode stores only the uncached tail as `input`; the
    // cache read is most of what the provider measured.
    h.f.host.push_raw(&assistant("msg_9001", 20, 880, false));
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
    // An aborted step's all-zero row is no reading: the learned overhead stands.
    h.f.host.push_raw(&assistant("msg_9002", 0, 0, true));
    let outcome = h.step().await;
    assert!(matches!(outcome, StepOutcome::Ceiling(_)), "{outcome:?}");
}

#[tokio::test(start_paused = true)]
async fn a_model_step_dropped_mid_hold_ends_its_run_once_the_host_goes_idle() {
    let h = hosted();
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let reply =
        h.f.call(&owner(), "session.send", send("next", "second"))
            .await
            .unwrap();
    // The plugin's connection closes while the step holds at the ceiling: the step
    // is dropped and never returns.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), h.step())
            .await
            .is_err()
    );
    // OpenCode gives up on the step and goes idle without an answer.
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    let status = run_of(&h, &reply).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    assert!(status["error"]["message"]
        .as_str()
        .is_some_and(|m| m.contains("step_abandoned")));
}

#[tokio::test(start_paused = true)]
async fn ceiling_hold_waits_for_a_view_and_never_outlasts_wait_ms() {
    let h = hosted();
    h.admit().await;
    let session_ref = h.session_ref();
    h.f.runner.compaction_limits(&session_ref, Some(30), None);
    // A turn is running when its model step reaches the ceiling.
    let run =
        h.f.call(&owner(), "session.send", send("next", "second"))
            .await
            .unwrap();
    let start = tokio::time::Instant::now();
    let outcome = h.step().await;
    let held = start.elapsed();
    let StepOutcome::Ceiling(detail) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(detail.cause, "view_timeout");
    assert!(
        held <= std::time::Duration::from_millis(2000 + 250),
        "held {held:?} past wait_ms"
    );
    assert!(held >= std::time::Duration::from_millis(2000));
    let ride =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|c| c["method"] == "compaction.ride")
            .cloned()
            .unwrap();
    assert_eq!(ride["params"]["cause"], "ceiling");
    // The run ends context_ceiling, and a newer view clears the refusal.
    let status =
        h.f.call(&owner(), "run.status", json!({"run_id": run["run_id"]}))
            .await
            .unwrap();
    assert_eq!(status["state"], "context_ceiling", "{status}");
    assert_eq!(status["context_ceiling"]["cause"], "view_timeout");
    let refused =
        h.f.call(&owner(), "session.send", send("again", "third"))
            .await
            .unwrap_err();
    assert_eq!(refused.code, errors::CONTEXT_CEILING);
    let view = h.summary_view(1, 1, false).await;
    h.deliver(&view).await;
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
}

#[tokio::test(start_paused = true)]
async fn ceiling_hold_reports_waiting_and_sends_once_a_smaller_view_arrives() {
    let h = Arc::new(hosted());
    h.admit().await;
    h.f.runner
        .compaction_limits(&h.session_ref(), Some(30), None);
    let view = h.summary_view(1, 1, false).await;
    h.f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    let later = h.clone();
    let delivered = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let waiting = later
            .compaction()
            .waiting(&later.session_ref())
            .expect("the hold is visible while it lasts");
        assert_eq!(waiting.reason, "context_ceiling_wait");
        later.deliver(&view).await;
    });
    let outcome = h.step().await;
    delivered.await.unwrap();
    assert_eq!(replaced_text(&outcome).as_deref(), Some("summary v1"));
    assert!(h.compaction().waiting(&h.session_ref()).is_none());
}

#[tokio::test(start_paused = true)]
async fn provider_overflow_error_fills_the_ceiling_ride_with_its_stated_limit() {
    let h = hosted();
    h.admit().await;
    h.f.host.push_raw(&json!({"info":{"id":"msg_9001","role":"assistant","time":{"created":9,"completed":9},"finish":"error","error":{"name":"ContextOverflowError","data":{"message":"prompt is too long: 300 tokens > 200 maximum"}}},"parts":[]}).to_string());
    h.read().await;
    let _ = h.step().await;
    let ride =
        h.mc.calls
            .lock()
            .unwrap()
            .iter()
            .find(|c| c["method"] == "compaction.ride")
            .cloned()
            .expect("an overflow pauses for a ride");
    assert_eq!(ride["params"]["cause"], "ceiling");
    assert_eq!(
        ride["params"]["overflow"],
        json!({"reported_limit_tokens": 200})
    );
}

#[tokio::test]
async fn native_marker_is_written_only_after_its_covering_view_applies() {
    let h = hosted();
    h.admit().await;
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    // Stored but not applied: no marker yet.
    h.read().await;
    assert!(h.f.host.session(|s| s.markers.is_empty()));
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    h.read().await;
    let markers = h.f.host.session(|s| s.markers.clone());
    assert_eq!(markers.len(), 1);
    let pair = &markers[0];
    assert_eq!(pair[0]["parts"][0]["type"], "compaction");
    assert_eq!(
        pair[0]["parts"][0]["tail_start_id"],
        json!(h.read().await["messages"][1]["mid"])
    );
    assert_eq!(pair[1]["info"]["summary"], true);
    assert_eq!(pair[1]["info"]["parentID"], pair[0]["info"]["id"]);
    // The marker rows never become transcript entries, and the outcome is announced.
    assert_eq!(h.read().await["messages"].as_array().unwrap().len(), 2);
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert!(last
        .events
        .iter()
        .any(|e| e.token() == "marker_outcome:applied:cut1"));
    // Later steps drop the marker pair and put the summary before the retained tail.
    let StepOutcome::Send(rendered) = h.step().await else {
        panic!()
    };
    assert!(rendered.edits.iter().any(
        |e| matches!(e, ShimEdit::Drop { from_mid, .. } if *from_mid == pair[0]["info"]["id"])
    ));
}

#[tokio::test]
async fn simulated_rollback_continues_above_every_published_floor() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    let published = h.bus.notices.lock().unwrap().clone();
    let seq_floor = published.iter().map(|n| n.seq).max().unwrap();
    let tag_floor = h
        .compaction()
        .ledger()
        .high_water(&h.session_ref())
        .unwrap();
    let session: SessionRecord =
        h.f.runner
            .store
            .read(&h.session_ref(), |tx| tx.session())
            .unwrap()
            .unwrap();
    // Roll the runner's compaction and tag records back to an empty store, as a
    // restore from an older backup would.
    h.f.store
        .with_conn_fenced(|conn| {
            for table in [
                "runner_compaction_state",
                "runner_compaction_notice",
                "runner_compaction_lineage",
                "runner_tag_part",
                "runner_tag_message",
                "runner_tag_session",
                "harness_compaction_state",
            ] {
                conn.execute(&format!("DELETE FROM {table}"), [])?;
            }
            Ok(())
        })
        .unwrap();
    h.f.runner
        .continue_after_loss(
            &h.session_ref(),
            LostFloors {
                tag: tag_floor,
                notice_seq: seq_floor,
                lineage_generation: session.lineage_generation + 5,
            },
        )
        .await
        .unwrap();
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    assert!(published
        .iter()
        .all(|n| n.lineage_id != after["lineage_id"].as_str().unwrap()));
    assert!(after["lineage_id"]
        .as_str()
        .unwrap()
        .starts_with(&format!("lin_g{}_", session.lineage_generation + 6)));
    // The same message bytes, under new tag numbers above the floor.
    assert_eq!(
        after["messages"][1]["message"],
        before["messages"][1]["message"]
    );
    let tag = after["messages"][1]["tags"][0]["tag"].as_str().unwrap();
    let number: u64 = tag.trim_matches('§').parse().unwrap();
    assert!(
        number > tag_floor,
        "{tag} reuses a number at or below {tag_floor}"
    );
    let notices = h.bus.notices.lock().unwrap().clone();
    let next = &notices[published.len()];
    assert_eq!(next.seq, seq_floor + 1, "the next notice id is new");
    assert_eq!(next.lineage_id, after["lineage_id"].as_str().unwrap());
    assert!(next.descends_from.is_none());
    assert!(next.applied_view_version.is_none());
    assert!(!next
        .events
        .iter()
        .any(|e| e.token().starts_with("revert_below")));
    // Setup's initial message renders again.
    assert_eq!(
        replaced_text(&h.step().await).as_deref(),
        Some("memory head")
    );
}

#[tokio::test]
async fn runner_detects_its_own_lost_tags_and_moves_lineage() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    let floor = h
        .compaction()
        .ledger()
        .high_water(&h.session_ref())
        .unwrap();
    h.f.store
        .with_conn_fenced(|conn| {
            conn.execute("DELETE FROM runner_tag_part", [])?;
            conn.execute("DELETE FROM runner_tag_message", [])?;
            conn.execute("DELETE FROM runner_tag_session", [])?;
            Ok(())
        })
        .unwrap();
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    let tag = after["messages"][0]["tags"][0]["tag"].as_str().unwrap();
    assert!(tag.trim_matches('§').parse::<u64>().unwrap() > floor);
}

#[tokio::test]
async fn host_edit_keeps_shared_prefix_tags_and_announces_descent() {
    let h = hosted();
    h.admit().await;
    let before = h.read().await;
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("edited reply");
        s.rows[1] = row.to_string();
    }
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before["lineage_id"]);
    assert_eq!(after["messages"][0]["tags"], before["messages"][0]["tags"]);
    assert_ne!(
        after["messages"][1]["tags"][0]["tag"],
        before["messages"][1]["tags"][0]["tag"]
    );
    let last = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    let descent = last.descends_from.expect("a fork names its shared prefix");
    assert_eq!(descent.lineage_id, before["lineage_id"].as_str().unwrap());
    assert_eq!(descent.through_ordinal, 0);
}

fn provider_route(module: &str, versions: Option<&[(&str, &str)]>) -> Binding {
    let mut binding = binding_as(module);
    binding.identity = BindIdentity::new("/tmp/project", "runner", "s1");
    binding.stamp = None;
    binding.role_versions = versions.map(|v| {
        v.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    });
    binding
}

#[tokio::test]
async fn only_the_sessions_declared_provider_reads_on_a_runner_route() {
    let h = hosted();
    h.admit().await;
    let owner_page = h.read().await;
    let declared = provider_route("magic-context", Some(&[("llm-runner", "v1")]));
    let page =
        h.f.call(&declared, "session.read", json!({"from_ordinal": 0}))
            .await
            .unwrap();
    assert_eq!(page["lineage_id"], owner_page["lineage_id"]);
    assert_eq!(
        page["messages"][1]["message"],
        owner_page["messages"][1]["message"]
    );
    // Every provider declares the role it speaks, the session's own included.
    for refused in [
        provider_route("magic-context", None),
        provider_route("other-provider", Some(&[("llm-runner", "v1")])),
        provider_route("other-provider", None),
        provider_route("magic-context", Some(&[("tool-provider", "v1")])),
    ] {
        let error =
            h.f.call(&refused, "session.read", json!({}))
                .await
                .unwrap_err();
        assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
    }
    let error =
        h.f.call(&declared, "session.send", send("x", "y"))
            .await
            .unwrap_err();
    assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
}

#[tokio::test]
async fn deleting_the_session_erases_its_tags_views_and_notices() {
    let h = hosted();
    h.admit().await;
    h.read().await;
    h.f.call(&owner(), "harness.delete", json!({}))
        .await
        .unwrap();
    let count = |table: &str| -> i64 {
        h.f.store
            .with_read(|c| c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)))
            .unwrap()
    };
    assert_eq!(count("runner_tag_part"), 0);
    assert_eq!(count("runner_compaction_notice"), 0);
    assert_eq!(count("harness_compaction_state"), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_root_shares_the_daemons_canonical_session_identity() {
    let h = hosted();
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let mut admitted = owner();
    admitted.identity = BindIdentity::new(&link, "opencode", "s1");
    let mut params = send("hello there", "first");
    params["plan"] = plan();
    h.f.call(&admitted, "session.send", params).await.unwrap();
    h.f.host.answer(&h.f.host.only(), "reply", None);
    let page =
        h.f.call(&admitted, "session.read", json!({}))
            .await
            .unwrap();
    // The host keeps the admitted spelling; shared identity uses the canonical root.
    assert_eq!(
        h.f.host.launches.lock().unwrap()[0].project_root,
        link.to_string_lossy()
    );
    let canonical = cortexkit_paths::ProjectRootId::from_path_allowing_missing(&real)
        .unwrap()
        .as_path()
        .to_path_buf();
    let expected =
        cortexkit_role_llm_runner::session_ref("opencode", &canonical.to_string_lossy(), "s1");
    let notices = h.bus.notices.lock().unwrap().clone();
    assert!(!notices.is_empty());
    assert!(notices.iter().all(|n| n.session_ref == expected));
    // A provider's read bind is found whether it carries the daemon's canonical
    // spelling or the original symlinked one.
    for root in [&canonical, &link] {
        let mut route = provider_route("magic-context", Some(&[("llm-runner", "v1")]));
        route.identity = BindIdentity::new(root, "runner", "s1");
        assert_eq!(route.session_ref().unwrap(), expected);
        let read = h.f.call(&route, "session.read", json!({})).await.unwrap();
        assert_eq!(read["lineage_id"], page["lineage_id"]);
        assert_eq!(read["messages"], page["messages"]);
    }
}

/// Send `prompt` on a session with no compaction provider, with or without a plan,
/// and answer its turn.
async fn plain_turn(h: &Hosted, prompt: &str, send_id: &str, plan: Option<Value>) -> Value {
    let mut params = send(prompt, send_id);
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    let reply = h.f.call(&owner(), "session.send", params).await.unwrap();
    h.f.host
        .answer(&h.f.host.only(), &format!("answer to {prompt}"), None);
    reply
}

#[tokio::test]
async fn a_session_without_a_compaction_provider_tags_every_entry_and_resolves_them() {
    let h = hosted();
    plain_turn(&h, "untagged plan héllo", "first", None).await;
    let page = h.read().await;
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2, "{page}");
    for message in messages {
        assert!(
            message["tags"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row.get("tag").is_some()),
            "an entry without a tagged part: {message}"
        );
    }
    let tag = messages[0]["tags"][0]["tag"].as_str().unwrap().to_owned();
    let resolved =
        h.f.call(&owner(), "session.resolve", json!({"tag": tag}))
            .await
            .unwrap();
    assert_eq!(resolved["content"], "untagged plan héllo");
    assert_eq!(resolved["ordinal"], 0);
    assert_eq!(resolved["part"], messages[0]["tags"][0]["part"]);
    // The next run's tags continue above the first run's.
    plain_turn(&h, "second", "second", None).await;
    let later = h.read().await;
    assert_eq!(later["messages"][0]["tags"], messages[0]["tags"]);
    let number = |row: &Value| -> u64 {
        row["tag"]
            .as_str()
            .unwrap()
            .trim_matches('§')
            .parse()
            .unwrap()
    };
    assert!(number(&later["messages"][2]["tags"][0]) > number(&messages[1]["tags"][0]));
}

#[tokio::test]
async fn resolve_refuses_unknown_and_malformed_tags_and_bad_ranges_by_name() {
    let h = hosted();
    plain_turn(&h, "range héllo", "first", None).await;
    let page = h.read().await;
    let tag = page["messages"][0]["tags"][0]["tag"]
        .as_str()
        .unwrap()
        .to_owned();
    let owner = owner();
    let call = |params: Value| h.f.call(&owner, "session.resolve", params);
    let error = call(json!({"tag": "§9999§"})).await.unwrap_err();
    assert_eq!(error.code, errors::UNKNOWN_TAG, "{error:?}");
    for malformed in ["§0§", "12", "§012§"] {
        let error = call(json!({"tag": malformed})).await.unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail.unwrap()["field"], "tag", "{malformed}");
    }
    for (start, end) in [(0, 12), (3, 2)] {
        let error = call(json!({"tag": tag, "range": {"start": start, "end": end}}))
            .await
            .unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], "range");
    }
    let ranged = call(json!({"tag": tag, "range": {"start": 6, "end": 11}}))
        .await
        .unwrap();
    assert_eq!(ranged["content"], "héllo");
    let empty = call(json!({"tag": tag, "range": {"start": 11, "end": 11}}))
        .await
        .unwrap();
    assert_eq!(empty["content"], "");
}

#[tokio::test]
async fn render_tags_without_a_provider_prefixes_tagged_text_and_skips_provider_state() {
    let h = hosted();
    let mut plan = worker_plan();
    plan["render_tags"] = json!(true);
    let reply = plain_turn(&h, "rendered prompt", "first", Some(plan)).await;
    assert_ne!(reply["state"], "error", "{reply}");
    // A model text part that carries provider metadata renders as stored.
    let native = h.f.host.session(|s| s.native.clone());
    h.f.host.push_raw(
        &json!({"info": {"id": "msg_9100", "sessionID": native, "role": "assistant", "finish": "stop",
            "time": {"created": 9100, "completed": 9100}},
            "parts": [{"id": "prt_9100", "type": "text", "text": "stateful", "metadata": {"openai": {"itemId": "msg_x"}}}]})
        .to_string(),
    );
    let page = h.read().await;
    let StepOutcome::Send(rendered) = h.step().await else {
        panic!("no rendered step")
    };
    let prefixed: Vec<(String, String)> = rendered
        .edits
        .iter()
        .filter_map(|edit| match edit {
            ShimEdit::Prepend { mid, text, .. } => Some((mid.clone(), text.clone())),
            _ => None,
        })
        .collect();
    let mid = |i: usize| page["messages"][i]["mid"].as_str().unwrap().to_owned();
    let tag = |i: usize| {
        page["messages"][i]["tags"][0]["tag"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // User text and plain model text carry `§N§ `; the stateful text does not.
    assert!(
        prefixed.contains(&(mid(0), format!("{} ", tag(0)))),
        "{prefixed:?}"
    );
    assert!(
        prefixed.contains(&(mid(1), format!("{} ", tag(1)))),
        "{prefixed:?}"
    );
    assert!(
        !prefixed.iter().any(|(m, _)| m == "msg_9100"),
        "{prefixed:?}"
    );
    // Its tag still exists and resolves.
    assert!(page["messages"][2]["tags"][0]["tag"].is_string());
}
