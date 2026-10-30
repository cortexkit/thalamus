//! Tests use native Pi journal rows and PiHeadHost, which controls a Pi started
//! outside the module. Pi itself remains responsible for appending the draft.
use super::*;
use crate::compaction::{
    client::{Client, Error as ClientError, Transport},
    contract::{
        lineage::MessageRef,
        notice::{AdvanceNotice, ViewReady},
        view::{CompactionView, ViewCut, ViewRange},
    },
    publisher,
    service::{Compaction, Project, Rendered, Routes},
};
use pi_cut::{CompactionReport, CutOpen};
use std::sync::atomic::{AtomicUsize, Ordering};
use thalamus_runner_core::compaction::{SignedPolicy, SourceStep, TagRender};

struct SetupProvider(Arc<Mutex<Option<CompactionView>>>);
#[async_trait::async_trait]
impl Transport for SetupProvider {
    async fn request(&self, body: Vec<u8>, _: std::time::Duration) -> Result<Vec<u8>, ClientError> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let reply = match body["method"].as_str().unwrap() {
            "role.describe" => {
                json!({"majors":[{"version":"compaction-provider/v1","ops":crate::compaction::contract::REQUIRED_OPS}],"implementation_version":"test","capabilities":[]})
            }
            "compaction.setup" => {
                json!({"answer":"ready","request_id":body["params"]["request_id"],
                "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},
                    "replacement":[{"type":"message","id":"head","message":{"role":"user","content":"memory"}}]}})
            }
            "view.get" => json!({"answer":"view","view":self.0.lock().unwrap().clone().unwrap()}),
            _ => panic!("unexpected provider request: {body}"),
        };
        Ok(reply.to_string().into_bytes())
    }
}
impl Routes for SetupProvider {
    fn client(&self, _: &str, _: Project<'_>) -> Client {
        Client::new(Arc::new(SetupProvider(self.0.clone())))
    }
}
struct NoticeBus;
#[async_trait::async_trait]
impl publisher::Bus for NoticeBus {
    async fn publish_advance(&self, _: &AdvanceNotice) -> Result<(), &'static str> {
        Err("retain_for_assertions")
    }
}

struct Rig {
    f: tests::Fixture,
    runner: Arc<Runner>,
    reference: String,
    old: String,
    rendered: Rendered,
    offered: Arc<Mutex<Option<CompactionView>>>,
}

fn connect(
    f: &tests::Fixture,
    reference: &str,
    offered: &Arc<Mutex<Option<CompactionView>>>,
) -> Arc<Runner> {
    let pi = Arc::new(crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap());
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([("pi".into(), pi.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    let session = runner.session(reference).unwrap().unwrap();
    pi.attach(
        &session.key,
        reference,
        session.host.as_ref().unwrap().id.clone(),
        crate::pi_head::Model {
            model: session.host_model.clone().unwrap(),
            context_window: 200_000,
            max_output_tokens: Some(4096),
        },
    )
    .unwrap();
    let tick = f.clock.clone();
    runner.set_compaction(
        Compaction::open(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            Arc::new(SetupProvider(offered.clone())),
            Arc::new(NoticeBus),
            Arc::new(move || tick.load(Ordering::SeqCst)),
        )
        .unwrap(),
    );
    runner
}

impl Rig {
    async fn prepared() -> Self {
        let f = tests::fixture();
        let owner = tests::owner();
        f.call(&owner,"session.send",json!({"prompt":"template","send_id":"template","model":{"provider":"anthropic","model":"claude-opus-5"}})).await.unwrap();
        let mut session = f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = owner;
        binding.identity.harness = "pi".into();
        let reference = binding.session_ref().unwrap();
        session.harness = "pi".into();
        session.head = true;
        session.key = "pi-cut-host".into();
        session.lineage_generation = 1;
        session.lineage = super::compaction::lineage_id(&reference, 1);
        session.launch.session_ref = reference.clone();
        session.setup_lineage = None;
        session.setup_failure = None;
        session.render_tags = true;
        session.compaction = Some(serde_json::from_value(json!({"item":{"provider":"magic-context","params":{"serializer_profile":"pi"},"composition":{},"render_tags":true}})).unwrap());
        let rows = [
            json!({"type":"message","id":"pi-user","parentId":null,"timestamp":"2026-10-30T00:00:00Z","message":{"role":"user","content":"keep the checkpoint"}}),
            json!({"type":"message","id":"pi-assistant","parentId":"pi-user","timestamp":"2026-10-30T00:00:01Z","message":{"role":"assistant","content":[{"type":"text","text":"retained answer"}],"stopReason":"stop"}}),
        ];
        f.runner.store.write(&reference, |tx| {
            tx.put_session(&session,1_000_000)?;
            for (i,row) in rows.iter().enumerate() {
                tx.append_transcript(&session,&[store::transcript::NewEntry {raw:&row.to_string(),written_at:100+i as u64,run_id:None,delivered_as:None,tag_rendered:true}])?;
            }
            tx.put_transport(&json!({"lineage":session.lineage,"pushes":[{"kind":"interrupt","id":"keep-push"}]}))?;
            tx.put_view(&session.lineage,&json!({"view_version":0,"edits":[]}))
        }).unwrap();
        let offered = Arc::new(Mutex::new(None));
        let runner = connect(&f, &reference, &offered);
        let replacement = json!({"type":"message","id":"pi-head","message":{"role":"user","content":[{"type":"text","text":"Pi summary"}]}});
        let view = CompactionView::new(
            &reference,
            1,
            &session.lineage,
            MessageRef {
                ordinal: 1,
                mid: "pi-assistant".into(),
            },
            vec![
                ViewRange::replace(0, 1, json!([replacement.clone()]).to_string()),
                ViewRange::keep(1, 2),
            ],
        )
        .with_cut(ViewCut::new("pi-cut", 0));
        let (transcript, harness) = runner.pi_cut_transcript(&reference, &session).unwrap();
        let engine = runner.compaction().unwrap().engine(&reference).unwrap();
        let intake = engine
            .intake(
                &ViewReady::for_view(&view),
                &view,
                &session.lineage,
                &transcript,
                0,
            )
            .unwrap();
        let boundary = engine
            .prepare_cuts_from(SourceStep {
                lineage: &session.lineage,
                source: transcript.as_slice(),
                tags: TagRender::Off,
                provider: "anthropic",
                harness: &harness,
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            })
            .unwrap();
        assert!(
            engine.staged_cut().is_some(),
            "cut was not staged: {intake:?} {boundary:?}"
        );
        let rendered = Rendered {
            version: 1,
            edits: vec![crate::bridge::shim::Edit::Replace {
                from: 0,
                to: 1,
                messages: vec![replacement],
            }],
        };
        runner
            .prepare_cut(&reference, &session, &rendered)
            .await
            .unwrap();
        let rig = Self {
            f,
            runner,
            reference,
            old: session.lineage,
            rendered,
            offered,
        };
        assert_eq!(
            rig.pending()["ready"],
            true,
            "Pi preparation did not become ready"
        );
        rig
    }
    fn pending(&self) -> Value {
        self.runner
            .store
            .snapshot(&self.reference, |tx| tx.prepared_cut::<Value>())
            .unwrap()
            .unwrap_or(Value::Null)
    }
    fn lineage(&self) -> String {
        self.runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .lineage
    }
    async fn activate(&self) -> Value {
        self.runner
            .pi_cut_dispatch(
                &self.reference,
                "/pi/cut/activate",
                json!({"cut_id":"pi-cut"}),
            )
            .await
            .unwrap()
    }
    async fn confirm(&self) -> Value {
        self.runner
            .pi_cut_dispatch(
                &self.reference,
                "/pi/cut/confirm",
                json!({"cut_id":"pi-cut","entry_id":"pi-compaction"}),
            )
            .await
            .unwrap()
    }
    fn restart(&mut self) {
        self.runner = connect(&self.f, &self.reference, &self.offered);
    }
    fn changes(&self) -> usize {
        self.runner
            .store
            .events_after(&self.reference, None, 100)
            .unwrap()
            .iter()
            .filter(|(_, event)| event["event"] == "lineage_changed")
            .count()
    }
}

#[tokio::test]
async fn pi_cut_commits_only_after_confirm() {
    let h = Rig::prepared().await;
    let go = h.activate().await;
    assert_eq!(go["go"], true);
    assert_eq!(
        h.lineage(),
        h.old,
        "go committed the lineage before Pi confirmed its append"
    );
    assert!(h
        .runner
        .compaction()
        .unwrap()
        .engine(&h.reference)
        .unwrap()
        .applied()
        .is_none());
    assert_eq!(h.pending()["pi"]["activating"], true);
    assert_eq!(h.changes(), 0);
    assert_eq!(
        h.activate().await,
        go,
        "activation retry changed the durable draft"
    );
    let confirmed = h.confirm().await;
    assert_ne!(h.lineage(), h.old);
    assert_eq!(confirmed["entry_id"], "pi-compaction");
    assert_eq!(h.confirm().await, confirmed);
    assert_eq!(h.changes(), 1);
    assert!(h.pending().is_null());
    let lineage = h.lineage();
    h.runner
        .store
        .snapshot(&h.reference, |tx| {
            assert_eq!(
                tx.entry_catalog(&lineage)?.entry_count,
                2,
                "compaction consumed an ordinal"
            );
            assert_eq!(tx.window_cut(&lineage)?.unwrap().mid, "pi-compaction");
            assert_eq!(tx.transport()?.1["pushes"][0]["id"], "keep-push");
            Ok(())
        })
        .unwrap();
    assert_eq!(
        h.runner
            .pi_cut_dispatch(
                &h.reference,
                "/pi/cut/confirm",
                json!({"cut_id":"pi-cut","entry_id":"other"})
            )
            .await
            .unwrap_err(),
        "pi_cut_entry_changed"
    );
}

#[tokio::test]
async fn pi_prepared_draft_has_native_summary_and_checked_checkpoint_key() {
    let h = Rig::prepared().await;
    let go = h.activate().await;
    let head = cortexkit_role_llm_runner::read::HeadCut::new(
        "pi-user",
        thalamus_runner_core::compaction::notice::message_digest(
            &json!({"type":"message","id":"pi-user","parentId":null,"timestamp":"2026-10-30T00:00:00Z","message":{"role":"user","content":"keep the checkpoint"}}),
        ),
        100,
    );
    let native = h
        .runner
        .session(&h.reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    assert_eq!(
        go["draft"],
        json!({"type":"compaction","summary":"Pi summary","firstKeptEntryId":"pi-assistant",
        "details":{"cortexkit_checkpoint":{"tag_checkpoint":1,"message_count":1,"head_cut":head,"session":native},
            "thalamus_cut":{"cut_id":"pi-cut","lineage":go["successor"]["lineage"]}}})
    );
    // The contract's own reader finds the checkpoint in the draft Pi will append.
    let found = cortexkit_role_llm_runner::tags::pi_marker_checkpoint(&go["draft"], &native)
        .expect("the contract's reader found no checkpoint in the draft");
    assert_eq!(found.message_count, Some(1));
    assert_eq!(go["successor"]["first_ordinal"], 1);
    assert_eq!(go["successor"]["acked"]["mid"], "pi-assistant");
    assert_ne!(go["successor"]["view"], json!(null));
}

#[tokio::test]
async fn pi_cut_decline_keeps_every_old_line_render() {
    let h = Rig::prepared().await;
    for render in 1..=3 {
        let view = json!({"view_version":render,"edits":[{"op":"replace","from":0,"to":1,"messages":[{"type":"message","id":"visible","message":{"role":"user","content":format!("old render {render}")}}]}]});
        h.runner
            .store
            .write(&h.reference, |tx| {
                tx.put_view(&h.old, &view)?;
                tx.record_renders(1)?;
                Ok(())
            })
            .unwrap();
        assert_eq!(h.activate().await["reason"], "stale_cut_preparation");
        assert_eq!(h.lineage(), h.old);
        h.runner
            .store
            .snapshot(&h.reference, |tx| {
                assert_eq!(tx.stored_view(&h.old)?.unwrap(), view);
                assert_eq!(tx.render_seq()?, render);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(h.changes(), 0);
}

#[tokio::test]
async fn pi_cut_crash_before_append_rolls_back_on_open() {
    let mut h = Rig::prepared().await;
    let go = h.activate().await;
    h.restart();
    let reply = h
        .runner
        .pi_cut_on_open(&h.reference, CutOpen::default())
        .await
        .unwrap();
    assert_eq!(reply["rolled_back"], true);
    assert_eq!(h.lineage(), h.old);
    assert_eq!(h.pending()["abandoned"], true);
    assert_eq!(h.pending()["pi"]["activating"], false);
    assert_eq!(h.changes(), 0);
    assert_eq!(
        h.runner
            .pi_cut_dispatch(
                &h.reference,
                "/pi/cut/confirm",
                json!({"cut_id":"pi-cut","entry_id":"too-late"})
            )
            .await
            .unwrap_err(),
        "cut_not_activating"
    );
    let session = h.runner.session(&h.reference).unwrap().unwrap();
    h.runner
        .prepare_cut(&h.reference, &session, &h.rendered)
        .await
        .unwrap();
    let retry = h.activate().await;
    assert_eq!(retry["go"], true, "rollback prevented a later preparation");
    assert_ne!(retry["successor"]["lineage"], go["successor"]["lineage"]);
}

#[tokio::test]
async fn pi_cut_crash_after_append_confirms_on_open() {
    let mut h = Rig::prepared().await;
    let go = h.activate().await;
    h.restart();
    let report = CutOpen {
        newest_compaction: Some(CompactionReport {
            cut_id: "pi-cut".into(),
            entry_id: "pi-compaction".into(),
        }),
    };
    let reply = h
        .runner
        .pi_cut_on_open(&h.reference, report.clone())
        .await
        .unwrap();
    assert_eq!(reply["confirmed"], true);
    assert_eq!(h.lineage(), go["successor"]["lineage"].as_str().unwrap());
    h.runner.pi_cut_on_open(&h.reference, report).await.unwrap();
    h.confirm().await;
    assert_eq!(h.changes(), 1);
}

#[tokio::test]
async fn pi_cut_marker_outcome_is_on_the_next_notice_only_after_confirm() {
    let h = Rig::prepared().await;
    h.activate().await;
    let engine = h.runner.compaction().unwrap().engine(&h.reference).unwrap();
    assert!(engine.unpublished().unwrap().is_empty());
    h.confirm().await;
    let notices = engine.unpublished().unwrap();
    assert_eq!(notices.len(), 1);
    assert!(notices[0]
        .events
        .iter()
        .any(|event| event.token() == "marker_outcome:applied:pi-cut"));
    assert_eq!(notices[0].applied_view_version, Some(1));
    h.confirm().await;
    assert_eq!(engine.unpublished().unwrap().len(), 1);
}

struct ReadyView {
    ready: ViewReady,
    acks: AtomicUsize,
}
#[async_trait::async_trait]
impl crate::compaction::consumer::Delivery for ReadyView {
    fn ready(&self) -> &ViewReady {
        &self.ready
    }
    fn provider(&self) -> &str {
        "magic-context"
    }
    async fn ack(&self) -> Result<(), &'static str> {
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn newer_view(h: &Rig, lineage: &str, first: u64) -> CompactionView {
    CompactionView::new(&h.reference,2,lineage,MessageRef {ordinal:1,mid:"pi-assistant".into()},
        vec![ViewRange::replace(first,2,json!([{"type":"message","id":"new-head","message":{"role":"user","content":"newer Pi view"}}]).to_string())])
}

// The generic runner compaction source currently handles only OpenCode. Pass
// native Pi transcripts directly to the core APIs to test view intake and
// application without relying on that source's OpenCode body validation.
fn apply_reoffered_view_at_native_core_boundary(h: &Rig, view: &CompactionView) {
    let session = h.runner.session(&h.reference).unwrap().unwrap();
    let (transcript, harness) = h.runner.pi_cut_transcript(&h.reference, &session).unwrap();
    let engine = h.runner.compaction().unwrap().engine(&h.reference).unwrap();
    let first = transcript.first().unwrap().ordinal;
    let outcome = engine
        .intake_window_from(
            &ViewReady::for_view(view),
            view,
            &session.lineage,
            transcript.as_slice(),
            0,
            first,
        )
        .unwrap();
    assert_eq!(
        outcome,
        crate::compaction::contract::view::ViewDisposition::Apply
    );
    engine
        .step_holding_cuts_from(SourceStep {
            lineage: &session.lineage,
            source: transcript.as_slice(),
            tags: TagRender::Off,
            provider: "anthropic",
            harness: &harness,
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: 0,
        })
        .unwrap();
    assert_eq!(
        engine.applied().unwrap().0,
        2,
        "re-offered Pi view was not applied"
    );
}

async fn deferred_view_after_confirm(restart: bool) {
    let mut h = Rig::prepared().await;
    let go = h.activate().await;
    let view = newer_view(&h, go["successor"]["lineage"].as_str().unwrap(), 1);
    *h.offered.lock().unwrap() = Some(view.clone());
    if restart {
        h.restart();
    }
    let delivery = ReadyView {
        ready: ViewReady::for_view(&view),
        acks: AtomicUsize::new(0),
    };
    store::entries::take_visits();
    h.runner.compaction_deliver(&delivery).await;
    let visits = store::entries::take_visits();
    assert_eq!(
        visits.body_rows, 0,
        "newer view entered transcript intake before Pi settled the offered cut"
    );
    assert_eq!(
        delivery.acks.load(Ordering::SeqCst),
        0,
        "newer view was acknowledged before Pi settled the offered cut"
    );
    assert_eq!(h.pending()["version"], 1);
    assert_eq!(
        h.runner
            .compaction()
            .unwrap()
            .engine(&h.reference)
            .unwrap()
            .pending_version(),
        Some(1)
    );
    h.confirm().await;
    assert_eq!(
        h.runner
            .compaction()
            .unwrap()
            .engine(&h.reference)
            .unwrap()
            .applied()
            .unwrap()
            .0,
        1
    );
    apply_reoffered_view_at_native_core_boundary(&h, &view);
    assert_eq!(h.changes(), 1);
}

#[tokio::test]
async fn pi_cut_defers_newer_view_until_confirm() {
    deferred_view_after_confirm(false).await;
}

#[tokio::test]
async fn pi_cut_defers_newer_view_across_restart_until_confirm() {
    deferred_view_after_confirm(true).await;
}

async fn deferred_view_after_rollback(restart: bool) {
    let mut h = Rig::prepared().await;
    h.activate().await;
    let view = newer_view(&h, &h.old, 0);
    *h.offered.lock().unwrap() = Some(view.clone());
    if restart {
        h.restart();
    }
    let delivery = ReadyView {
        ready: ViewReady::for_view(&view),
        acks: AtomicUsize::new(0),
    };
    h.runner.compaction_deliver(&delivery).await;
    assert_eq!(delivery.acks.load(Ordering::SeqCst), 0);
    assert_eq!(
        h.runner
            .compaction()
            .unwrap()
            .engine(&h.reference)
            .unwrap()
            .pending_version(),
        Some(1)
    );
    h.runner
        .pi_cut_on_open(&h.reference, CutOpen::default())
        .await
        .unwrap();
    apply_reoffered_view_at_native_core_boundary(&h, &view);
    assert_eq!(h.lineage(), h.old);
    assert_eq!(h.changes(), 0);
}

#[tokio::test]
async fn pi_cut_rollback_releases_deferred_view() {
    deferred_view_after_rollback(false).await;
}

#[tokio::test]
async fn pi_cut_rollback_after_restart_releases_deferred_view() {
    deferred_view_after_rollback(true).await;
}

#[tokio::test]
async fn pi_cut_confirm_requires_matching_activating_identity() {
    let h = Rig::prepared().await;
    assert_eq!(
        h.runner
            .pi_cut_dispatch(
                &h.reference,
                "/pi/cut/confirm",
                json!({"cut_id":"pi-cut","entry_id":"early"})
            )
            .await
            .unwrap_err(),
        "cut_not_activating"
    );
    assert_eq!(
        h.runner
            .pi_cut_dispatch(
                &h.reference,
                "/pi/cut/activate",
                json!({"cut_id":"another"})
            )
            .await
            .unwrap()["reason"],
        "cut_not_ready"
    );
    h.activate().await;
    assert_eq!(
        h.runner
            .pi_cut_dispatch(
                &h.reference,
                "/pi/cut/confirm",
                json!({"cut_id":"another","entry_id":"wrong-cut"})
            )
            .await
            .unwrap_err(),
        "cut_not_activating"
    );
    assert_eq!(h.lineage(), h.old);
    assert_eq!(h.changes(), 0);
}

/// Pi's extension activates a cut by its id, so the watch names the ready cut.
#[tokio::test]
async fn a_ready_pi_cut_is_named_on_the_watch() {
    let h = Rig::prepared().await;
    let state = h
        .runner
        .store
        .snapshot(&h.reference, |tx| Ok(tx.transport()?.1))
        .unwrap();
    assert_eq!(state["cut_ready"], true);
    assert_eq!(state["cut_id"], "pi-cut");
}
