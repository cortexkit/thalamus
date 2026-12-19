//! The plan's end-of-turn word (llm-runner §9.27 `turn_end_word`) on the stand-in host,
//! for each harness that declares the group: admission takes a well-formed word and
//! refuses any other with nothing written, the word is part of the plan's identity, and
//! `session.plan_view` serves the word of the plan in force, never a pending plan's.
//!
//! A run with `THALAMUS_TURN_END_WORD_SAMPLES` naming a folder also writes the replies
//! these handlers gave there, for the apps and composers that read them.
use super::*;
use crate::runner::stand_in::{fixture_for, owner, Fixture};
use crate::runner::tests::{send, worker_plan};
use cortexkit_role_llm_runner::rungs;
use std::sync::atomic::Ordering;

const HARNESSES: [(&str, &str); 3] = [
    ("opencode2", host::OPENCODE2),
    ("pi", host::PI),
    ("claude-code", host::CLAUDE_CODE),
];

const PLAN_FIELD: &str = "plan.turn_end_word";

fn sample(name: &str, value: &Value) {
    let Some(directory) = std::env::var_os("THALAMUS_TURN_END_WORD_SAMPLES") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let mut encoded = serde_json::to_vec_pretty(value).unwrap();
    encoded.push(b'\n');
    std::fs::write(directory.join(name), encoded).unwrap();
}

fn owner_on(harness: &str) -> Binding {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    binding.set_folder("/tmp/project");
    binding
}

fn with_word(mut plan: Value, word: Value) -> Value {
    plan["turn_end_word"] = word;
    plan
}

/// The worker plan without its `bash` tool, so a change to it changes the tools.
fn without_bash() -> Value {
    let mut plan = worker_plan();
    plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "bash");
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

fn in_place(harness: &'static str) -> Fixture {
    let f = fixture_for(harness);
    f.host.in_place.store(true, Ordering::SeqCst);
    f
}

async fn admit(f: &Fixture, binding: &Binding, plan: Value) -> Result<Value, Refusal> {
    let mut params = send("first prompt", "first");
    params["plan"] = plan;
    let reply = f.call(binding, "session.send", params).await?;
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    Ok(reply)
}

/// Pi's plan view is served only once Pi has reported the order it offers the plan's
/// tools in, as its extension does after each install.
async fn report_pi_order(f: &Fixture, binding: &Binding) {
    if binding.harness() != host::PI {
        return;
    }
    let reference = binding.session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let surface = super::session_change::surface(&session);
    let names: Vec<&str> = surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    f.runner
        .report_pi_tool_order(
            &reference,
            &json!({"generation": surface["generation"], "names": names}),
            None,
        )
        .await
        .unwrap();
}

async fn plan_view(f: &Fixture, binding: &Binding) -> Value {
    report_pi_order(f, binding).await;
    let call = f.call(binding, "session.plan_view", json!({}));
    let view = if binding.harness() == host::OPENCODE2 {
        call.await
    } else {
        // The stand-in host stores OpenCode 2-shaped rows, which Pi's and Claude Code's
        // transcript readers can't take in, so observing such a stand-in session records
        // an error that refuses every read as `transient`. The plan view reads no
        // transcript, so it runs as a recovery read does, ignoring observation errors.
        super::recovery_reads::LOCAL_BODIES.scope((), call).await
    }
    .unwrap_or_else(|refusal| panic!("{}: plan view refused: {refusal:?}", binding.harness()));
    // Every reply decodes through the contract's own closed reader.
    serde_json::from_value::<cortexkit_role_llm_runner::plan_view::PlanView>(view.clone())
        .unwrap_or_else(|error| panic!("{}: {error}: {view}", binding.harness()));
    view
}

/// Accept `plan` as generation `generation`; it waits for the next run's start.
async fn refresh(f: &Fixture, binding: &Binding, plan: Value, generation: u64) {
    let reply = f
        .call(
            binding,
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": generation}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("the refresh was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], generation, "{reply}");
}

/// Put the pending change in effect at a run's start, as an in-place host does: the
/// runner offers it and the host confirms it installed it.
async fn apply(f: &Fixture, binding: &Binding, generation: u64) {
    let reference = binding.session_ref().unwrap();
    let offer = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offer["generation"], generation, "{offer}");
    f.runner
        .confirm_surface(&reference, generation, true, "")
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, generation);
}

#[tokio::test]
async fn each_declaring_harness_describes_the_group_with_its_prerequisites() {
    for (name, harness) in HARNESSES {
        let f = fixture_for(harness);
        let binding = owner_on(harness);
        let describe = f.call(&binding, "role.describe", json!({})).await.unwrap();
        let contract = cortexkit_role_llm_runner::describe::check_describe(&describe)
            .unwrap_or_else(|problems| panic!("{name}: {problems:?}"));
        for group in [groups::TURN_END_WORD, groups::PLANS, groups::PLAN_VIEW] {
            assert!(contract.declares(group), "{name} must declare {group}");
        }
        assert!(groups_for_harness(harness).contains(&groups::TURN_END_WORD));
        sample(&format!("role-describe-{name}.json"), &describe);
    }
    // The fallback list serves no `session.plan_view`, which the group requires; Antigravity
    // serves the view but not the word yet.
    assert!(!GROUPS.contains(&groups::PLAN_VIEW));
    for listed in [GROUPS_ANTIGRAVITY, GROUPS] {
        assert!(!listed.contains(&groups::TURN_END_WORD));
    }
}

#[test]
fn a_host_without_the_group_refuses_a_plan_carrying_the_word() {
    let plan = with_word(worker_plan(), json!("sent"));
    for listed in [GROUPS_ANTIGRAVITY, GROUPS] {
        let refused = plan::PlanSpec::decode(plan.as_object().unwrap(), false, listed).unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS);
        assert_eq!(refused.detail, Some(json!({"field": PLAN_FIELD})));
    }
    for (_, harness) in HARNESSES {
        let spec = plan::PlanSpec::decode(
            plan.as_object().unwrap(),
            false,
            groups_for_harness(harness),
        )
        .unwrap();
        assert_eq!(spec.turn_end_word.as_deref(), Some("sent"));
    }
}

#[tokio::test]
async fn admission_takes_a_well_formed_word_and_refuses_any_other_writing_nothing() {
    let refused_words = [
        Value::Null,
        json!(42),
        json!(""),
        json!(" sent"),
        json!("sent "),
        json!("sent\u{a0}"),
        json!("se\tnt"),
        json!("se\nnt"),
        json!("se\rnt"),
        json!("se\u{7f}nt"),
        json!("se\u{2028}nt"),
        json!("123456789012345678901234567890123"),
        // 34 bytes in 17 characters: the limit counts bytes.
        json!("é".repeat(17)),
    ];
    for (name, harness) in HARNESSES {
        for word in &refused_words {
            let f = fixture_for(harness);
            let binding = owner_on(harness);
            let refused = admit(&f, &binding, with_word(worker_plan(), word.clone()))
                .await
                .unwrap_err();
            assert_eq!(refused.code, errors::INVALID_PARAMS, "{name} {word}");
            assert_eq!(
                refused.detail,
                Some(json!({"field": PLAN_FIELD})),
                "{name} {word}"
            );
            let reference = binding.session_ref().unwrap();
            assert!(
                f.runner.session(&reference).unwrap().is_none(),
                "{name}: a refused word wrote the session ({word})"
            );
            if word == "sent " {
                sample(
                    &format!("admission-refusal-{name}.json"),
                    &serde_json::to_value(&refused).unwrap(),
                );
            }
        }
        for word in [
            "a".to_owned(),
            "sent".to_owned(),
            "é".repeat(16),
            "Done.".into(),
        ] {
            let f = fixture_for(harness);
            let binding = owner_on(harness);
            admit(&f, &binding, with_word(worker_plan(), json!(word)))
                .await
                .unwrap_or_else(|refusal| panic!("{name} refused {word:?}: {refusal:?}"));
            let reference = binding.session_ref().unwrap();
            let session = f.runner.session(&reference).unwrap().unwrap();
            assert_eq!(
                session.turn_end_word.as_deref(),
                Some(word.as_str()),
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn a_refresh_with_a_malformed_word_is_refused_and_changes_nothing() {
    for (name, harness) in HARNESSES {
        let f = in_place(harness);
        let binding = owner_on(harness);
        admit(&f, &binding, with_word(worker_plan(), json!("sent")))
            .await
            .unwrap();
        let reference = binding.session_ref().unwrap();
        let before = serde_json::to_value(f.runner.session(&reference).unwrap().unwrap()).unwrap();
        let refused = f
            .call(
                &binding,
                "session.refresh",
                json!({"plan": with_word(without_bash(), json!("sent\n")), "policy": "immediately", "generation": 1}),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS, "{name}");
        assert_eq!(refused.detail, Some(json!({"field": PLAN_FIELD})), "{name}");
        let after = serde_json::to_value(f.runner.session(&reference).unwrap().unwrap()).unwrap();
        assert_eq!(before, after, "{name}: a refused refresh wrote the session");
    }
}

#[test]
fn the_word_is_part_of_the_plans_identity() {
    let without = plan::identity(worker_plan().as_object().unwrap()).unwrap();
    let sent =
        plan::identity(with_word(worker_plan(), json!("sent")).as_object().unwrap()).unwrap();
    let done =
        plan::identity(with_word(worker_plan(), json!("done")).as_object().unwrap()).unwrap();
    assert_ne!(without, sent);
    assert_ne!(sent, done);
    assert_ne!(without, done);
    let spec = plan::PlanSpec::decode(
        with_word(worker_plan(), json!("sent")).as_object().unwrap(),
        false,
        GROUPS_OPENCODE2,
    )
    .unwrap();
    assert_eq!(spec.identity, sent);
}

#[tokio::test]
async fn an_admitted_sessions_plan_identity_covers_its_word() {
    let f = fixture_for(host::OPENCODE2);
    let binding = owner_on(host::OPENCODE2);
    let plan = with_word(worker_plan(), json!("sent"));
    admit(&f, &binding, plan.clone()).await.unwrap();
    let reference = binding.session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.plan_identity.as_deref(),
        Some(plan::identity(plan.as_object().unwrap()).unwrap().as_str())
    );
}

/// The word of the plan in force is served; a pending plan's word is not, until that plan
/// applies at a run's start; a plan without a word leaves it out again.
#[tokio::test]
async fn plan_view_serves_the_word_in_force_and_never_a_pending_ones() {
    for (name, harness) in HARNESSES {
        let f = in_place(harness);
        let binding = owner_on(harness);
        admit(&f, &binding, worker_plan()).await.unwrap();
        let view = plan_view(&f, &binding).await;
        assert!(view.get("turn_end_word").is_none(), "{name}: {view}");

        // A pending plan's word waits with it.
        refresh(&f, &binding, with_word(without_bash(), json!("sent")), 1).await;
        let view = plan_view(&f, &binding).await;
        assert_eq!(view["generation"], 0, "{name}: {view}");
        assert_eq!(view["pending"]["generation"], 1, "{name}: {view}");
        assert!(view.get("turn_end_word").is_none(), "{name}: {view}");
        sample(&format!("plan-view-pending-{name}.json"), &view);

        apply(&f, &binding, 1).await;
        let view = plan_view(&f, &binding).await;
        assert_eq!(view["generation"], 1, "{name}: {view}");
        assert!(view.get("pending").is_none(), "{name}: {view}");
        assert_eq!(view["turn_end_word"], "sent", "{name}: {view}");
        sample(&format!("plan-view-applied-{name}.json"), &view);

        // A newer word waits while the applied one is still served.
        refresh(&f, &binding, with_word(worker_plan(), json!("done")), 2).await;
        let view = plan_view(&f, &binding).await;
        assert_eq!(view["generation"], 1, "{name}: {view}");
        assert_eq!(view["pending"]["generation"], 2, "{name}: {view}");
        assert_eq!(view["turn_end_word"], "sent", "{name}: {view}");
        sample(
            &format!("plan-view-applied-word-pending-change-{name}.json"),
            &view,
        );
        apply(&f, &binding, 2).await;
        assert_eq!(
            plan_view(&f, &binding).await["turn_end_word"],
            "done",
            "{name}"
        );

        // A plan without a word takes the applied one away when it applies.
        refresh(&f, &binding, without_bash(), 3).await;
        assert_eq!(
            plan_view(&f, &binding).await["turn_end_word"],
            "done",
            "{name}"
        );
        apply(&f, &binding, 3).await;
        let view = plan_view(&f, &binding).await;
        assert_eq!(view["generation"], 3, "{name}: {view}");
        assert!(view.get("turn_end_word").is_none(), "{name}: {view}");
    }
}

/// The word is display data: nothing the host is given for the model (the system text,
/// the tools, the launch, the messages it holds) carries it.
#[tokio::test]
async fn the_word_never_reaches_the_host() {
    const WORD: &str = "quokka-closing-word";
    for (name, harness) in HARNESSES {
        let f = in_place(harness);
        let binding = owner_on(harness);
        admit(&f, &binding, with_word(worker_plan(), json!(WORD)))
            .await
            .unwrap();
        let reference = binding.session_ref().unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        assert_eq!(session.turn_end_word.as_deref(), Some(WORD));
        let surface = super::session_change::surface(&session).to_string();
        let launch = serde_json::to_string(&session.launch).unwrap();
        let rows = f
            .host
            .sessions
            .lock()
            .unwrap()
            .values()
            .flat_map(|held| held.rows.iter().map(Value::to_string))
            .collect::<Vec<_>>();
        assert!(!rows.is_empty(), "{name}: the host holds the first prompt");
        for (what, text) in [("surface", &surface), ("launch", &launch)]
            .into_iter()
            .chain(rows.iter().map(|row| ("message", row)))
        {
            assert!(
                !text.contains(WORD),
                "{name}: the {what} carries the word: {text}"
            );
        }
    }
}

/// A stored record names the word as one optional member. The record types take no
/// `deny_unknown_fields`, as in every earlier build, so a build that predates the member
/// reads the record and ignores it; this build reads a record written before it.
#[tokio::test]
async fn a_stored_record_with_the_word_reads_without_it_and_with_members_it_does_not_know() {
    let f = in_place(host::OPENCODE2);
    let binding = owner_on(host::OPENCODE2);
    admit(&f, &binding, with_word(worker_plan(), json!("sent")))
        .await
        .unwrap();
    refresh(&f, &binding, with_word(without_bash(), json!("done")), 1).await;
    let reference = binding.session_ref().unwrap();
    let stored = serde_json::to_value(f.runner.session(&reference).unwrap().unwrap()).unwrap();
    assert_eq!(stored["turn_end_word"], "sent");
    assert_eq!(stored["change"]["pending"]["turn_end_word"], "done");
    if let Some(directory) = std::env::var_os("THALAMUS_TURN_END_WORD_RECORD") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("stored-session-record.json"),
            serde_json::to_vec_pretty(&stored).unwrap(),
        )
        .unwrap();
    }

    let mut older = stored.clone();
    older.as_object_mut().unwrap().remove("turn_end_word");
    older["change"]["pending"]
        .as_object_mut()
        .unwrap()
        .remove("turn_end_word");
    let read: SessionRecord = serde_json::from_value(older).unwrap();
    assert_eq!(read.turn_end_word, None);
    assert_eq!(read.change.pending.unwrap().turn_end_word, None);

    let mut newer = stored;
    newer["a_later_member"] = json!("kept by no one");
    newer["change"]["pending"]["a_later_member"] = json!(1);
    let read: SessionRecord = serde_json::from_value(newer).unwrap();
    assert_eq!(read.turn_end_word.as_deref(), Some("sent"));
    assert_eq!(
        read.change.pending.unwrap().turn_end_word.as_deref(),
        Some("done")
    );
}

/// The system text the stand-in's providers answer, the same before and after a change.
const SYSTEM: &str = "Keep these bytes.";

/// The plan prefrontal sends to roll the word out: the session's own plan with only
/// `turn_end_word` added, so its system text, tools and modules are the same.
fn word_only() -> Value {
    with_word(worker_plan(), json!("sent"))
}

/// A session on `harness` admitted with the worker plan, idle after its first run.
async fn idle_on(harness: &'static str) -> (Fixture, Binding, String) {
    let f = in_place(harness);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), SYSTEM.into());
    let binding = owner_on(harness);
    admit(&f, &binding, worker_plan()).await.unwrap();
    let reference = binding.session_ref().unwrap();
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    (f, binding, reference)
}

/// What a run's start does on `harness`, as its host calls it before the run's first
/// model request: OpenCode 2's plugin and Claude Code's gateway ask with the runner's
/// own run state (`opencode2::endpoint`, `claude_code::host::run_start`), Pi's
/// extension from `before_agent_start` (`pi_head::open`). Each then asks for the run's
/// surface.
async fn run_start(f: &Fixture, harness: &str, reference: &str) -> Value {
    use super::plan_notes::{note_form, Protocol, RunStart};
    let route = "anthropic/claude-opus-5";
    let form = note_form(Protocol::AnthropicMessages, "claude-opus-5");
    let start = if harness == host::PI {
        RunStart::Host
    } else {
        RunStart::Runner
    };
    if harness == host::CLAUDE_CODE {
        f.runner
            .run_start_reconcile_with_thinking_mode(reference, Some(route), form, start, None)
            .await
            .unwrap();
    } else {
        f.runner
            .run_start_reconcile(reference, Some(route), form, start)
            .await
            .unwrap();
    }
    f.runner.run_start_surface(reference).await.unwrap()
}

/// The model input the host holds or is handed: the surface's system text and tools,
/// and the messages in its history.
fn model_input(f: &Fixture, reference: &str) -> Value {
    let session = f.runner.session(reference).unwrap().unwrap();
    let surface = super::session_change::surface(&session);
    json!({
        "system_text": surface["system_text"],
        "tools": surface["tools"],
        "messages": f.host.session(|held| held.rows.clone()),
    })
}

fn has_system_prefix(f: &Fixture, reference: &str) -> bool {
    f.store
        .with_read(|db| {
            db.query_row(
                "SELECT COUNT(*) FROM harness_runner_system WHERE session_ref=?1",
                [reference],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap()
        > 0
}

fn plan_applied_reasons(f: &Fixture, reference: &str) -> Vec<Value> {
    f.runner
        .store
        .events_after(reference, None, 1000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .filter(|event| event["event"] == "plan_applied")
        .map(|event| event["reason"].clone())
        .collect()
}

/// Accept the word-only change under `policy` (and, with `escalate`, move it to that
/// policy with `session.refresh_policy` after accepting it under `on_history_rebuild`),
/// then pin what happens on `harness`: nothing until the next run starts, then it
/// applies with no plan note, no rebuild or cache-change mark, no relaunch, and the
/// host's system text, tools and history byte for byte as before.
async fn word_only_change(harness: &'static str, policy: &str, escalate: bool) {
    let name = format!("{harness} {policy} escalate={escalate}");
    let (f, binding, reference) = idle_on(harness).await;
    // A frozen system prefix the runner keeps for the session: a rebuild would drop it.
    f.store
        .with_conn_fenced(|db| {
            db.execute(
                "INSERT INTO harness_runner_system(session_ref,lineage,model,host) VALUES (?1,'lineage','model','host')",
                [&reference],
            )
        })
        .unwrap();
    let before = f.runner.session(&reference).unwrap().unwrap();
    let input = model_input(&f, &reference);
    assert_eq!(input["system_text"], SYSTEM, "{name}");
    assert!(!input["tools"].as_array().unwrap().is_empty(), "{name}");
    let events_before = plan_applied_reasons(&f, &reference).len();

    let accepted_policy = if escalate {
        rungs::ON_HISTORY_REBUILD
    } else {
        policy
    };
    let reply = f
        .call(
            &binding,
            "session.refresh",
            json!({"plan": word_only(), "policy": accepted_policy, "generation": 1}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("{name}: refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{name}: {reply}");
    assert_eq!(reply["applies_from_next_run"], true, "{name}: {reply}");
    if escalate {
        let moved = f
            .call(
                &binding,
                "session.refresh_policy",
                json!({"send_id": "escalate", "policy": policy, "generation": 1}),
            )
            .await
            .unwrap_or_else(|refusal| panic!("{name}: policy refused: {refusal:?}"));
        assert_eq!(
            moved["pending"],
            json!({"generation": 1, "policy": policy}),
            "{name}: {moved}"
        );
    }

    // Accepted, it touches no surface and waits; nothing for the model is written.
    let session = f.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.as_ref().expect("pending");
    assert_eq!(pending.policy, policy, "{name}");
    assert!(pending.surfaces().is_empty(), "{name}");
    assert!(!pending.tools_changed, "{name}");
    assert!(!pending.system_changed, "{name}");
    assert!(pending.system_note.is_none(), "{name}");
    assert!(pending.removed.is_empty(), "{name}");
    assert_eq!(pending.turn_end_word.as_deref(), Some("sent"), "{name}");
    assert_eq!(session.baseline.applied_generation, 0, "{name}");
    assert!(session.change.notes.is_empty(), "{name}");
    assert!(session.change.reconcile.is_none(), "{name}");
    assert!(
        f.runner
            .pending_note_texts(&reference, &session.change)
            .is_empty(),
        "{name}: a plan note is owed"
    );
    let form = super::plan_notes::note_form(
        super::plan_notes::Protocol::AnthropicMessages,
        "claude-opus-5",
    );
    assert!(!f.runner.owes_plan_note(&reference, form), "{name}");

    // Not idle: neither the sweep nor an idle boundary applies it, however long it waits.
    f.clock.fetch_add(7 * 24 * 60 * 60 * 1000, Ordering::SeqCst);
    let sweep = f.runner.sweep_session(&reference).unwrap().unwrap();
    assert!(sweep.pending_no_surface(), "{name}");
    assert!(!sweep.change_due(), "{name}");
    let mut guard = Some(f.runner.lock(&reference).await);
    assert!(
        !f.runner.apply_change(&reference, &mut guard).await.unwrap(),
        "{name}: applied idle"
    );
    drop(guard);
    let waiting = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(waiting.baseline.applied_generation, 0, "{name}");
    assert!(waiting.turn_end_word.is_none(), "{name}");

    // The next run's start applies it, offering the surface in effect, not an install.
    let offered = run_start(&f, harness, &reference).await;
    assert_eq!(offered["generation"], 1, "{name}: {offered}");
    assert_ne!(offered["install"], true, "{name}: {offered}");
    assert_eq!(offered["system_text"], input["system_text"], "{name}");
    assert_eq!(offered["tools"], input["tools"], "{name}");
    let applied = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(applied.baseline.applied_generation, 1, "{name}");
    assert!(applied.change.pending.is_none(), "{name}");
    assert_eq!(applied.turn_end_word.as_deref(), Some("sent"), "{name}");
    // No plan note, rebuild or cache-change mark.
    assert!(applied.change.notes.is_empty(), "{name}");
    assert!(applied.change.noted.is_none(), "{name}");
    assert!(applied.change.reconcile.is_none(), "{name}");
    assert!(
        !applied.change.ride_due,
        "{name}: a surface-change ride is due"
    );
    assert!(!applied.change.flush_requested, "{name}");
    assert!(applied.change.mid_run.is_none(), "{name}");
    assert!(f.runner.stored_floor(&reference).is_none(), "{name}");
    assert!(
        has_system_prefix(&f, &reference),
        "{name}: the system prefix was dropped"
    );
    assert_eq!(
        plan_applied_reasons(&f, &reference)[events_before..],
        [json!("no_surface")],
        "{name}"
    );
    // No relaunch: the same host session, launch and registrations.
    assert_eq!(applied.launches, before.launches, "{name}");
    assert_eq!(applied.host, before.host, "{name}");
    assert_eq!(applied.launch, before.launch, "{name}");
    assert_eq!(applied.registrations, before.registrations, "{name}");
    assert_eq!(applied.compaction, before.compaction, "{name}");
    // The host holds and is handed byte-identical system text, tools and history.
    assert_eq!(
        serde_json::to_vec(&model_input(&f, &reference)).unwrap(),
        serde_json::to_vec(&input).unwrap(),
        "{name}"
    );
}

/// The policies a word-only change can be sent under on `harness`: each rung its
/// baseline lists for system text and tools, and `notes_until_rebuild` (`plan_notes`).
async fn policies(harness: &'static str) -> Vec<String> {
    let (f, binding, _) = idle_on(harness).await;
    let baseline = f
        .call(&binding, "session.baseline", json!({}))
        .await
        .unwrap();
    let rungs = &baseline["baseline"]["rungs"];
    assert_eq!(rungs["tools"], rungs["system_text"], "{harness}");
    let mut policies: Vec<String> = serde_json::from_value(rungs["system_text"].clone()).unwrap();
    assert!(groups_for_harness(harness).contains(&groups::PLAN_NOTES));
    policies.push(cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD.to_owned());
    policies
}

async fn word_only_change_on(harness: &'static str) {
    let policies = policies(harness).await;
    assert_eq!(policies.len(), 6, "{harness}: {policies:?}");
    for policy in &policies {
        word_only_change(harness, policy, false).await;
    }
    for policy in [
        rungs::IMMEDIATELY,
        cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD,
    ] {
        word_only_change(harness, policy, true).await;
    }
}

#[tokio::test]
async fn a_word_only_change_applies_at_the_next_run_start_unseen_on_opencode2() {
    word_only_change_on(host::OPENCODE2).await;
}

#[tokio::test]
async fn a_word_only_change_applies_at_the_next_run_start_unseen_on_pi() {
    word_only_change_on(host::PI).await;
}

#[tokio::test]
async fn a_word_only_change_applies_at_the_next_run_start_unseen_on_claude_code() {
    word_only_change_on(host::CLAUDE_CODE).await;
}
