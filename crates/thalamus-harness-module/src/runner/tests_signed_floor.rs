//! The signed floor (llm-runner §11.1.1, compaction contract W3.5) through the runner: a
//! plan change that changes the model's tools records the floor in the write that applies
//! it, every later step of a session on a model that binds signed reasoning leaves out
//! the signed parts at or before it, the floor survives a module restart with the same
//! plan, a view that edits before it is accepted, and an undo that takes its entry out
//! moves it to the newest entry left before it.
use super::*;
use crate::neutral::plan::HostPlan;
use crate::runner::stand_in::{binding_as, fixture, owner, Fixture};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::{Undo, UndoWitness};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// A model whose signed reasoning Anthropic binds to the request prefix.
const BOUND: &str = "claude-opus-5-5";

fn bound_send(prompt: &str, send_id: &str) -> Value {
    json!({"prompt": prompt, "send_id": send_id,
        "model": {"provider": "anthropic", "model": BOUND}})
}

/// The worker plan, naming Magic Context as the session's compaction provider.
fn compacted_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// `plan` without tool `name`: its provider answers every other tool as before.
fn without_tool(mut plan: Value, name: &str) -> Value {
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if let Some(tools) = provider["tools"].as_array_mut() {
            tools.retain(|tool| tool["name"] != name);
        }
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// A runner whose host renders compaction, with `Mc` answering the provider's calls and
/// declaring `compaction-signed-floor/v1` when `declares`.
fn compacting(declares: bool) -> (Fixture, Arc<Mc>) {
    let f = fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    if declares {
        mc.provides
            .lock()
            .unwrap()
            .push(cortexkit_role_compaction::COMPACTION_SIGNED_FLOOR_PROVIDES.to_owned());
    }
    attach_to_runner(&f.runner, &f.store, &mc);
    (f, mc)
}

fn key() -> String {
    owner().session_ref().unwrap()
}

/// A turn whose answer thinks with a signature (`SIG_<marker>`, as OpenCode 2 keeps an
/// Anthropic signature), then says something; `plan` starts the session. Answers the id
/// of the answer's message.
async fn thought(f: &Fixture, plan: Option<Value>, send_id: &str, marker: &str) -> String {
    let mut params = bound_send(&format!("prompt {marker}"), send_id);
    let native = json!({"signature": format!("SIG_{marker}")});
    answer_with_reasoning(f, plan, &mut params, marker, native).await
}

async fn encrypted_thought(f: &Fixture) -> String {
    let mut params = json!({"prompt":"first prompt", "send_id":"first",
        "model":{"provider":"openai", "model":"gpt-6.2-sol"}});
    answer_with_reasoning(
        f,
        Some(compacted_plan()),
        &mut params,
        "ONE",
        json!({"reasoningEncryptedContent":"OPAQUE"}),
    )
    .await
}

async fn answer_with_reasoning(
    f: &Fixture,
    plan: Option<Value>,
    params: &mut Value,
    marker: &str,
    native: Value,
) -> String {
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    f.call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.reply(
        &f.host.only(),
        json!([
            {"type": "reasoning", "text": format!("thought {marker}"),
                "native": native},
            {"type": "text", "text": format!("said {marker}")},
        ]),
    );
    f.observe(&key()).await;
    f.host.session(|session| {
        session.rows.last().unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    })
}

fn catalog_binds(f: &Fixture) {
    let fusiform = Arc::new(super::effort_catalog::tests::Fusiform::default());
    *fusiform.preserved_reasoning.lock().unwrap() = Some(true);
    f.runner
        .set_effort_catalog(super::effort_catalog::Catalog::new(fusiform));
}

#[tokio::test]
async fn opencode_catalog_bound_encrypted_reasoning_drops_after_view_rebuild() {
    let (f, _) = compacting(false);
    catalog_binds(&f);
    let mid = encrypted_thought(&f).await;
    assert!(dropped(&step(&f).await, &mid).is_empty());
    let view = View::seal_with_policy(
        1,
        dropping_first(&f).edits,
        Some(listed(&f)[0].clone()),
        Some("strip".into()),
    );
    let answer = f
        .call(&provider(), "session.apply_view", json!({"view":view}))
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    assert_eq!(dropped(&step(&f).await, &mid), ["0"]);
}

#[tokio::test]
async fn opencode_catalog_bound_encrypted_reasoning_drops_at_tool_change() {
    let (f, _) = compacting(false);
    catalog_binds(&f);
    let mid = encrypted_thought(&f).await;
    assert!(dropped(&step(&f).await, &mid).is_empty());
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key()).unwrap();
    assert_eq!(floor.through_mid, mid);
    assert_eq!(dropped(&step(&f).await, &mid), ["0"]);
    let whole = f.runner.transcript_reads_from_start.load(Ordering::Relaxed);
    let raw_drops = f.runner.floor_drops(&key(), None).await.unwrap();
    assert_eq!(raw_drops[&mid], ["0"]);
    assert_eq!(
        f.runner.transcript_reads_from_start.load(Ordering::Relaxed),
        whole
    );
    // The session record still decodes with the same type the previous build used.
    let raw = f
        .runner
        .store
        .read(&key(), |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    assert_eq!(raw["reasoning_floor"]["through_mid"], mid);
    assert_eq!(
        serde_json::from_value::<SessionRecord>(raw)
            .unwrap()
            .session,
        owner().identity.session
    );
}

#[tokio::test]
async fn opencode_catalog_false_keeps_opus_reasoning_after_rebuilding_the_prefix() {
    for model in ["claude-opus-5", "claude-opus-5-5"] {
        let (f, _) = compacting(false);
        let fusiform = Arc::new(super::effort_catalog::tests::Fusiform::default());
        *fusiform.preserved_reasoning.lock().unwrap() = Some(false);
        f.runner
            .set_effort_catalog(super::effort_catalog::Catalog::new(fusiform));
        let mut params = bound_send("first prompt", "first");
        params["model"]["model"] = json!(model);
        let mid = answer_with_reasoning(
            &f,
            Some(compacted_plan()),
            &mut params,
            "ONE",
            json!({"signature":"opaque"}),
        )
        .await;
        assert!(dropped(&step(&f).await, &mid).is_empty());
        apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
        assert!(f.runner.stored_floor(&key()).is_none());
        let answer = f
            .call(
                &provider(),
                "session.apply_view",
                json!({"view":dropping_first(&f)}),
            )
            .await
            .unwrap();
        assert_eq!(answer["answer"], "accepted", "{answer}");
        assert!(dropped(&step(&f).await, &mid).is_empty());
    }
}

#[tokio::test]
async fn opencode_legacy_floor_only_promotes_at_new_view() {
    let (f, _) = compacting(false);
    catalog_binds(&f);
    let mid = encrypted_thought(&f).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    f.runner
        .store
        .write(&key(), |tx| {
            let (_, ordinal) = tx.newest_assistant_entry(&session.lineage, None)?.unwrap();
            tx.put_signed_floor(&super::signed_floor::Floor {
                through_mid: mid.clone(),
                through_ordinal: ordinal,
                tools_digest: super::signed_floor::offered_tools(&session).digest(),
                signed_parts: None,
            })
        })
        .unwrap();
    let legacy = f.runner.stored_floor(&key()).unwrap();
    assert_eq!(legacy.signed_parts, None);
    let before = step(&f).await;
    assert!(dropped(&before, &mid).is_empty());
    assert_eq!(f.runner.stored_floor(&key()), Some(legacy.clone()));
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view":dropping_first(&f)}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    assert_eq!(f.runner.stored_floor(&key()), Some(legacy.clone()));
    assert_eq!(dropped(&step(&f).await, &mid), ["0"]);
    assert_eq!(
        f.runner.stored_floor(&key()),
        Some(super::signed_floor::Floor {
            signed_parts: Some(cortexkit_role_compaction::rules::SignedParts::Bound),
            ..legacy
        })
    );
}

/// The ids of the host's messages, oldest first.
fn listed(f: &Fixture) -> Vec<String> {
    f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    })
}

/// The plan the session's next model request renders from.
async fn step(f: &Fixture) -> HostPlan {
    f.runner
        .compaction_step(
            &key(),
            "surface",
            Some(("system", &serde_json::json!([]))),
            Some(f.clock.load(Ordering::SeqCst)),
            None,
        )
        .await
        .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
        .expect("the session is compacted")
        .plan
}

/// The parts `plan` leaves out of message `mid`.
fn dropped(plan: &HostPlan, mid: &str) -> Vec<String> {
    plan.drop.get(mid).cloned().unwrap_or_default()
}

/// Accept `plan` with an `immediately` refresh and apply it at the run boundary.
async fn apply(f: &Fixture, plan: Value, generation: u64) {
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": generation}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("the refresh was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], generation, "{reply}");
    let reference = key();
    let mut guard = Some(f.runner.lock(&reference).await);
    f.runner.apply_change(&reference, &mut guard).await.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, generation);
}

/// Magic Context calling the runner on its own `compaction-runner/v1` route.
fn provider() -> Binding {
    let mut binding = binding_as("magic-context");
    binding.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    binding
}

/// The view leaving out the session's first message, which every signed part after it
/// was generated after.
fn dropping_first(f: &Fixture) -> View {
    View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: listed(f)[0].clone(),
                part: None,
            },
        )],
    )
}

#[tokio::test]
async fn a_tool_change_records_a_floor_that_every_later_step_strips_across_a_restart() {
    let (mut f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    let before = step(&f).await;
    assert_eq!(dropped(&before, &first), Vec::<String>::new());
    assert!(f.runner.stored_floor(&key()).is_none());

    // The plan takes `bash` away: the model's tools change.
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f
        .runner
        .stored_floor(&key())
        .expect("the tool change recorded no signed floor");
    assert_eq!(floor.through_mid, first);
    let after = step(&f).await;
    assert_eq!(
        dropped(&after, &first),
        ["0"],
        "the step after the tool change still carries the signed reasoning before it"
    );

    // A turn after the change keeps its own reasoning, and the floor stays where it is.
    let second = thought(&f, None, "second", "TWO").await;
    let later = step(&f).await;
    assert_eq!(dropped(&later, &first), ["0"]);
    assert_eq!(dropped(&later, &second), Vec::<String>::new());

    // A restart renders the same plan from what the store holds.
    f.restart();
    assert_eq!(
        f.runner.stored_floor(&key()),
        Some(floor),
        "the floor didn't survive the restart"
    );
    assert_eq!(step(&f).await, later, "a restart renders other bytes");
}

/// A build from before floors writes the session record back as it read it, with only
/// the members it knows: the floor, kept beside the record, stays, and still applies.
#[tokio::test]
async fn a_record_rewritten_by_a_build_without_floors_keeps_the_floor() {
    let (f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key()).expect("no floor");
    // The older build's write: the whole record, with only the members it knows, none of
    // which is the floor.
    let mut record: Value = f
        .runner
        .store
        .read(&key(), |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    let known: SessionRecord = serde_json::from_value(record.clone()).unwrap();
    record = serde_json::to_value(&known).unwrap();
    assert!(record.get("signed_floor").is_none());
    let now = f.clock.load(Ordering::SeqCst);
    f.runner
        .store
        .write(&key(), |tx| tx.put_session(&record, now))
        .unwrap();
    assert_eq!(f.runner.stored_floor(&key()), Some(floor));
    assert_eq!(dropped(&step(&f).await, &first), ["0"]);
}

/// Put `definitions` in place of the session's tool definitions, as a build from before
/// floors applies a plan change: the record changes, the floor beside it doesn't.
fn change_tools_without_the_floor(f: &Fixture, definitions: Value) {
    let now = f.clock.load(Ordering::SeqCst);
    f.runner
        .store
        .write(&key(), |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.frozen.make_mut().insert(
                crate::runner::session_change::HOST_TOOLS.into(),
                definitions,
            );
            tx.put_session(&session, now)
        })
        .unwrap();
}

fn tool(name: &str, description: &str) -> Value {
    json!({"name": name, "description": description, "input_schema": {"type": "object"}})
}

/// A tool change applied while a build without floors ran leaves the floor's tools
/// digest behind the record's. The first step after this build starts sees that and
/// moves the floor to the newest entry before the request; later steps, and a start
/// whose digests match, move nothing.
#[tokio::test]
async fn a_tool_change_no_build_recorded_is_caught_before_the_next_request() {
    let (mut f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key()).expect("no floor");
    assert_eq!(floor.through_mid, first);

    // The rollback build runs a turn, then applies a tool change it keeps no floor for.
    f.restart();
    let second = thought(&f, None, "second", "TWO").await;
    change_tools_without_the_floor(
        &f,
        json!([tool("read", "Read a file."), tool("list", "List a folder.")]),
    );
    assert_eq!(f.runner.stored_floor(&key()), Some(floor.clone()));

    // This build again: its first step catches the change before the request.
    f.restart();
    let plan = step(&f).await;
    let caught = f.runner.stored_floor(&key()).expect("the floor went");
    assert_eq!(
        caught.through_mid, second,
        "the missed change moved no floor"
    );
    assert_ne!(caught.tools_digest, floor.tools_digest);
    assert_eq!(dropped(&plan, &first), ["0"]);
    assert_eq!(dropped(&plan, &second), ["0"]);

    // A restart whose digests match moves nothing, and renders the same plan.
    let third = thought(&f, None, "third", "THREE").await;
    let before = step(&f).await;
    f.restart();
    assert_eq!(step(&f).await, before);
    assert_eq!(f.runner.stored_floor(&key()), Some(caught));
    assert_eq!(dropped(&before, &third), Vec::<String>::new());
}

#[tokio::test]
async fn a_change_that_keeps_the_tools_records_no_floor() {
    let (f, _mc) = compacting(false);
    f.provider.texts.lock().unwrap().insert(
        "aft".into(),
        "A system-text item that will be removed.".into(),
    );
    thought(&f, Some(compacted_plan()), "first", "ONE").await;
    // Removing a nonempty system-text item changes only text: the tools stay as they were.
    let mut plan = compacted_plan();
    plan["system_text_items"]
        .as_array_mut()
        .unwrap()
        .truncate(1);
    apply(&f, plan, 1).await;
    assert_eq!(f.runner.stored_floor(&key()), None);
}

#[tokio::test]
async fn only_a_change_the_model_sees_moves_the_floor() {
    let (f, _mc) = compacting(false);
    thought(&f, Some(compacted_plan()), "first", "ONE").await;
    // A turn runs, so the change waits for its end.
    f.call(&owner(), "session.send", bound_send("prompt TWO", "second"))
        .await
        .unwrap();
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": without_tool(compacted_plan(), "bash"), "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap();
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    let pending = session.change.pending.clone().expect("the change waits");
    let tool = |name: &str, description: &str| json!({"name": name, "description": description, "input_schema": {"type": "object"}});
    let defs = json!([tool("read", "Read a file."), tool("edit", "Edit a file.")]);
    session
        .frozen
        .make_mut()
        .insert(crate::runner::session_change::HOST_TOOLS.into(), defs);
    let moves = |session: &SessionRecord, definitions: Value| {
        let mut pending = pending.clone();
        pending.tool_definitions = Some(Shared::new(definitions));
        crate::runner::signed_floor::change_moves(
            session,
            &pending,
            f.runner.session_binds_reasoning(session),
        )
    };
    // The same set, in another order, or offered as it was: no floor.
    assert!(!moves(
        &session,
        json!([tool("edit", "Edit a file."), tool("read", "Read a file.")])
    ));
    assert!(!moves(
        &session,
        json!([tool("read", "Read a file."), tool("edit", "Edit a file.")])
    ));
    // A description edited, a tool added (deferred or not, as no host here defers a plan
    // tool), or one taken away: the floor moves.
    assert!(moves(
        &session,
        json!([
            tool("read", "Read a whole file."),
            tool("edit", "Edit a file.")
        ])
    ));
    let mut deferred = tool("search", "Search.");
    deferred["defer_loading"] = json!(true);
    assert!(moves(
        &session,
        json!([
            tool("read", "Read a file."),
            tool("edit", "Edit a file."),
            deferred
        ])
    ));
    assert!(moves(&session, json!([tool("read", "Read a file.")])));
    // A session whose model doesn't bind signed reasoning records none.
    session.change.last_request = None;
    session.host_model = None;
    session.launch.model = Some(crate::management::OpenModel {
        id: "gpt-6.1-sol".into(),
        provider: "openai".into(),
    });
    assert!(!moves(&session, json!([tool("read", "Read a file.")])));
}

#[tokio::test]
async fn setup_and_conditions_name_the_floor_only_to_a_provider_that_declares_it() {
    for declares in [true, false] {
        let (f, mc) = compacting(declares);
        let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
        step(&f).await;
        apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
        thought(&f, None, "second", "TWO").await;
        // Setup again, as after the provider lost the session.
        f.runner
            .compaction()
            .unwrap()
            .sessions
            .setup_again(&key())
            .await
            .unwrap();
        step(&f).await;
        let setups = mc.calls_to("compaction.setup");
        assert_eq!(setups.len(), 2, "Setup wasn't called again: {setups:?}");
        let setup = &setups.last().unwrap()["params"];
        // The notice a successful Setup owes goes out with the session's next write.
        f.runner.compaction_wrote(&key());
        let notices = || mc.calls_to("compaction.notice");
        let owed = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while notices().is_empty() && tokio::time::Instant::now() < owed {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(!notices().is_empty(), "no notice went out after Setup");
        let named: Vec<Value> = notices()
            .into_iter()
            .chain(mc.calls_to("compaction.ride"))
            .map(|call| call["params"]["conditions"]["signed_floor"].clone())
            .filter(|floor| !floor.is_null())
            .collect();
        if declares {
            assert_eq!(setup["signed_floor"], json!({"through": first}), "{setup}");
            assert!(!named.is_empty(), "no notice named the floor");
            assert!(
                named
                    .iter()
                    .all(|floor| floor == &json!({"through": first})),
                "{named:?}"
            );
        } else {
            assert!(setup.get("signed_floor").is_none(), "{setup}");
            assert!(named.is_empty(), "{named:?}");
        }
    }
}

/// The waiting case of compaction contract W3.5: a view that edits before the floor
/// keeps covered signed parts, which the view library's check (with the floor) counts as
/// already left out, so the view is accepted; the step still strips them.
#[tokio::test]
async fn a_view_editing_before_the_floor_is_accepted_and_the_step_still_strips() {
    // Without a floor the same view breaks the signed part after its edit.
    let (f, _mc) = compacting(false);
    thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": dropping_first(&f)}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "refused", "{answer}");

    let (f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": dropping_first(&f)}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let plan = step(&f).await;
    assert!(
        plan.items.iter().all(|item| !matches!(item,
            cortexkit_compaction_view::render::PlanItem::Entry { mid, .. } if *mid == listed(&f)[0])),
        "the view didn't apply"
    );
    assert_eq!(dropped(&plan, &first), ["0"]);
}

/// The host's answers to an undo's checks, from the ids it still lists (oldest first)
/// and the survivor its walk found, all in one page.
struct Witness {
    listed: Vec<String>,
    survivor: Option<String>,
}

#[async_trait::async_trait]
impl UndoWitness for Witness {
    async fn holds(&self, mid: &str) -> Result<bool, String> {
        Ok(self.listed.iter().any(|id| id == mid))
    }
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
        let at = self
            .survivor
            .as_ref()
            .and_then(|survivor| self.listed.iter().position(|id| id == survivor))
            .unwrap_or(0);
        Ok((self.listed[..at].iter().rev().cloned().collect(), true))
    }
}

/// An undo of the floor's own entry moves the floor, in the undo's write, to the newest
/// entry left before it, which covers what it covered. A view editing before the new
/// floor is accepted, and the step strips through it.
#[tokio::test]
async fn an_undo_past_the_floor_moves_it_to_the_newest_entry_left() {
    let (f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    let second = thought(&f, None, "second", "TWO").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key());
    assert_eq!(floor.map(|floor| floor.through_mid), Some(second.clone()));

    // A person undoes the second answer on the host.
    let keep: Vec<String> = listed(&f)
        .into_iter()
        .take_while(|mid| *mid != second)
        .collect();
    let id = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&id)
        .unwrap()
        .rows
        .retain(|row| keep.iter().any(|mid| row["id"] == *mid));
    let survivor = keep
        .iter()
        .rev()
        .find(|mid| f.runner.message_stored(&key(), mid).unwrap())
        .cloned();
    let witness = Witness {
        listed: keep,
        survivor: survivor.clone(),
    };
    let undone = f
        .runner
        .undo_in_place(&key(), survivor.as_deref(), &witness)
        .await
        .unwrap();
    assert_eq!(undone, Undo::Cut);
    let floor = f
        .runner
        .stored_floor(&key())
        .expect("the undo cleared the floor");
    assert_eq!(floor.through_mid, first);

    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": dropping_first(&f)}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    assert_eq!(dropped(&step(&f).await, &first), ["0"]);
}

/// A line cut short of the floor's entry and of every assistant entry before it keeps the
/// floor as it was: the entries can come back, and the compaction provider keeps the floor
/// it was told about. While its entry is off the line the floor covers nothing, so a
/// request renders and a view is checked as without it; once the entry is back the floor
/// strips what it stripped before, and a view relying on it is accepted again.
#[tokio::test]
async fn a_floor_whose_history_is_cut_short_is_kept_and_applies_again_when_its_entry_returns() {
    let (f, _mc) = compacting(false);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key()).expect("no floor");
    assert_eq!(floor.through_mid, first);
    assert_eq!(dropped(&step(&f).await, &first), ["0"]);

    // The line is cut to the session's first prompt: no assistant entry is left at or
    // before the floor's.
    let id = f.host.only();
    let rows = f.host.session(|session| session.rows.clone());
    let prompt = listed(&f)[0].clone();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&id)
        .unwrap()
        .rows
        .retain(|row| row["id"] == prompt.as_str());
    let witness = Witness {
        listed: vec![prompt.clone()],
        survivor: Some(prompt.clone()),
    };
    let undone = f
        .runner
        .undo_in_place(&key(), Some(&prompt), &witness)
        .await
        .unwrap();
    assert_eq!(undone, Undo::Cut);
    assert_eq!(
        f.runner.stored_floor(&key()),
        Some(floor.clone()),
        "the floor changed when its entry left the line"
    );

    // Without its entry the floor covers nothing: the request renders, nothing is
    // stripped, and a view is checked as on a session without a floor.
    let plan = step(&f).await;
    assert!(plan.drop.is_empty(), "{:?}", plan.drop);
    let drops = f.runner.floor_drops(&key(), None).await.unwrap();
    assert!(drops.is_empty(), "{drops:?}");
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": View::seal(1, Vec::new())}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");

    // The history comes back with the floor's entry: the floor applies again, with no
    // write, and a view whose edit only the floor makes valid is accepted.
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows = rows;
    f.observe(&key()).await;
    assert!(
        f.runner.message_stored(&key(), &first).unwrap(),
        "the floor's entry isn't back on the line"
    );
    assert_eq!(f.runner.stored_floor(&key()), Some(floor));
    assert_eq!(dropped(&step(&f).await, &first), ["0"]);
    let drops = f.runner.floor_drops(&key(), None).await.unwrap();
    assert_eq!(drops.get(&first), Some(&vec!["0".to_owned()]), "{drops:?}");
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": View::seal(2, vec![Edit::new(2, EditOp::Drop { mid: prompt, part: None })])}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
}

/// A turn whose answer only says something, with no reasoning to sign.
async fn said(f: &Fixture, send_id: &str, marker: &str) -> String {
    f.call(
        &owner(),
        "session.send",
        bound_send(&format!("prompt {marker}"), send_id),
    )
    .await
    .unwrap();
    f.host.reply(
        &f.host.only(),
        json!([{"type": "text", "text": format!("said {marker}")}]),
    );
    f.observe(&key()).await;
    f.host.session(|session| {
        session.rows.last().unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    })
}

/// The newest notice since the `from`th the provider received whose `signed_floor`
/// passes `wanted`, asking the runner for one until it arrives.
async fn notice_naming(
    f: &Fixture,
    mc: &Mc,
    from: usize,
    wanted: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        f.runner.compaction_wrote(&key());
        let notices = mc.calls_to("compaction.notice");
        if let Some(notice) = notices
            .iter()
            .skip(from)
            .rev()
            .find(|notice| wanted(&notice["params"]["conditions"]["signed_floor"]))
        {
            return notice["params"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no such notice: {:?}",
            &notices[from.min(notices.len())..]
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// The `signed_floor` the provider's next Setup names.
async fn setup_floor(f: &Fixture, mc: &Mc) -> Value {
    f.runner
        .compaction()
        .unwrap()
        .sessions
        .setup_again(&key())
        .await
        .unwrap();
    step(f).await;
    let setups = mc.calls_to("compaction.setup");
    setups.last().unwrap()["params"]["signed_floor"].clone()
}

/// A floor whose entry is off the session's history is kept, but the provider is told of
/// none, in Setup and in notices' conditions, until that entry is back; then it is told of
/// it again, with the floor as stored all along (compaction contract W3.5).
#[tokio::test]
async fn a_floor_whose_entry_is_off_the_history_is_reported_absent_until_it_returns() {
    let (f, mc) = compacting(true);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    let floor = f.runner.stored_floor(&key()).expect("no floor");
    assert_eq!(floor.through_mid, first);
    let named = json!({"through": first});
    assert_eq!(setup_floor(&f, &mc).await, named);

    // The line is cut to the session's first prompt.
    let id = f.host.only();
    let rows = f.host.session(|session| session.rows.clone());
    let prompt = listed(&f)[0].clone();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&id)
        .unwrap()
        .rows
        .retain(|row| row["id"] == prompt.as_str());
    let witness = Witness {
        listed: vec![prompt.clone()],
        survivor: Some(prompt.clone()),
    };
    let from = mc.calls_to("compaction.notice").len();
    f.runner
        .undo_in_place(&key(), Some(&prompt), &witness)
        .await
        .unwrap();
    notice_naming(&f, &mc, from, Value::is_null).await;
    assert_eq!(
        setup_floor(&f, &mc).await,
        Value::Null,
        "Setup named a floor whose entry is off the history"
    );
    assert_eq!(f.runner.stored_floor(&key()), Some(floor.clone()));

    // The entry comes back: the floor is named again, as it was stored all along.
    let from = mc.calls_to("compaction.notice").len();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows = rows;
    f.observe(&key()).await;
    notice_naming(&f, &mc, from, |floor| *floor == named).await;
    assert_eq!(setup_floor(&f, &mc).await, named);
    assert_eq!(f.runner.stored_floor(&key()), Some(floor));
}

/// A floor whose entry is on the history but before the applied view's cut is still
/// named: it is on the history, though the window a step or notice reads starts after it.
#[tokio::test]
async fn a_floor_before_the_views_cut_is_still_reported() {
    let (f, mc) = compacting(true);
    let first = thought(&f, Some(compacted_plan()), "first", "ONE").await;
    step(&f).await;
    apply(&f, without_tool(compacted_plan(), "bash"), 1).await;
    assert_eq!(
        f.runner.stored_floor(&key()).map(|floor| floor.through_mid),
        Some(first.clone())
    );
    said(&f, "second", "TWO").await;
    // The view cuts through the floor's entry; the turn after it, with nothing signed,
    // is the window.
    let answer = f
        .call(
            &provider(),
            "session.apply_view",
            json!({"view": View::seal(1, vec![Edit::new(1, EditOp::Cut { through: first.clone() })])}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    step(&f).await;
    let base = f
        .runner
        .compaction()
        .unwrap()
        .sessions
        .window_base(&key())
        .unwrap()
        .expect("the view's cut starts a window");
    assert_eq!(base.through, first);

    let from = mc.calls_to("compaction.notice").len();
    said(&f, "third", "THREE").await;
    let named = json!({"through": first});
    let notice = notice_naming(&f, &mc, from, |_| true).await;
    assert!(
        notice["entries"]
            .as_array()
            .is_some_and(|entries| entries.iter().all(|entry| entry["mid"] != first.as_str())),
        "{notice}"
    );
    assert_eq!(notice["conditions"]["signed_floor"], named, "{notice}");
    assert_eq!(setup_floor(&f, &mc).await, named);
}
