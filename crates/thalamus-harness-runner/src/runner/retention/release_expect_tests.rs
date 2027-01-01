use super::*;
use crate::runner::stand_in::{binding_as, fixture, fixture_for, owner, Fixture};
use crate::runner::tests::{send, worker_plan};
use cortexkit_role_llm_runner::{read::HeadInput, session_retention::ReleaseExpect};
use std::{sync::atomic::Ordering::SeqCst, time::Duration};

const WAIT: Duration = Duration::from_secs(5);

async fn sample(
    f: &Fixture,
    binding: &Binding,
    name: &str,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let result = f.call(binding, method, params.clone()).await;
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_RELEASE_EXPECT") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let response = match &result {
            Ok(answer) => json!({"answer":answer}),
            Err(error) => json!({"refusal":error}),
        };
        let pair = json!({"request":{"method":method,"params":params},"response":response});
        std::fs::write(
            dir.join(format!("{name}.json")),
            serde_json::to_string_pretty(&pair).unwrap() + "\n",
        )
        .unwrap();
    }
    result
}

async fn sample_release(
    f: &Fixture,
    binding: &Binding,
    name: &str,
    params: Value,
) -> Result<Value, Refusal> {
    sample(f, binding, name, ops::SESSION_RELEASE, params).await
}

async fn head(f: &Fixture, binding: &Binding) -> Value {
    f.call(binding, ops::SESSION_HEAD, json!({})).await.unwrap()
}

fn release_for(head: &Value) -> Value {
    let head: HeadMeta = serde_json::from_value(head.clone()).unwrap();
    json!(ReleaseRequest::new().with_expect(ReleaseExpect::from_head(&head)))
}

#[tokio::test]
async fn release_expect_switch_advertises_and_admits_together() {
    for (profile, supported) in [
        (host::OPENCODE2, true),
        (host::CLAUDE_CODE, true),
        (host::PI, true),
        (host::ANTIGRAVITY, true),
        // Every shipped harness serves `session.release`. A harness name the runner has no
        // operation list for gets the general list, which leaves that operation out.
        ("unlisted", false),
    ] {
        let f = fixture_for(profile);
        let mut binding = owner();
        binding.identity.harness = profile.to_owned();
        let on = sample(
            &f,
            &binding,
            &format!("{profile}-on-describe"),
            ops::ROLE_DESCRIBE,
            json!({}),
        )
        .await
        .unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&on).unwrap();
        assert_eq!(
            on["majors"][0]["ops"]
                .as_array()
                .unwrap()
                .contains(&json!(ops::SESSION_RELEASE)),
            supported,
            "{profile}"
        );
        assert_eq!(
            on["session_retention"].get("release_expect"),
            supported.then_some(&Value::Bool(true))
        );
        if supported {
            let request =
                json!(ReleaseRequest::new().with_expect(ReleaseExpect::new("missing", 0)));
            assert_eq!(
                sample_release(&f, &binding, &format!("{profile}-on-absent"), request)
                    .await
                    .unwrap(),
                json!({"state":"absent"})
            );
        }
        f.runner.disable_release_expect_for_test();
        let off = sample(
            &f,
            &binding,
            &format!("{profile}-off-describe"),
            ops::ROLE_DESCRIBE,
            json!({}),
        )
        .await
        .unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&off).unwrap();
        assert!(off["session_retention"].get("release_expect").is_none());
        if supported {
            let request =
                json!(ReleaseRequest::new().with_expect(ReleaseExpect::new("missing", 0)));
            let error = sample_release(&f, &binding, &format!("{profile}-off-expect"), request)
                .await
                .unwrap_err();
            assert_eq!(error.code, errors::INVALID_PARAMS);
            assert_eq!(error.detail, Some(json!({"field":"expect"})));
            assert_eq!(
                sample_release(
                    &f,
                    &binding,
                    &format!("{profile}-off-unconditional"),
                    json!({})
                )
                .await
                .unwrap(),
                json!({"state":"absent"})
            );
        } else {
            let original = sample_release(
                &f,
                &binding,
                &format!("{profile}-unserved-unconditional"),
                json!({}),
            )
            .await
            .unwrap_err();
            let expect = json!(ReleaseRequest::new().with_expect(ReleaseExpect::new("missing", 0)));
            let conditional =
                sample_release(&f, &binding, &format!("{profile}-unserved-expect"), expect)
                    .await
                    .unwrap_err();
            assert_eq!(json!(conditional), json!(original), "{profile}");
        }
    }
}

#[tokio::test]
async fn release_expect_exact_idle_head_releases() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        ops::SESSION_SEND,
        send("synthetic prompt", "first"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "synthetic answer");
    f.observe(&reference).await;
    let current = sample(&f, &binding, "on-idle-head", ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(current["last_run_state"]["state"], "completed");
    assert!(current["last_ordinal"].is_u64());
    let request = release_for(&current);
    for (name, value) in [
        ("incarnation", json!("stale")),
        ("history_version", json!(u64::MAX)),
    ] {
        let mut mismatch = request.clone();
        mismatch["expect"][name] = value;
        let error = sample_release(&f, &binding, &format!("on-stale-{name}"), mismatch)
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::REVISION_CHANGED);
        assert_eq!(error.detail, Some(json!({"head":current})));
    }
    assert_eq!(
        sample_release(&f, &binding, "on-exact-idle-deleted", request)
            .await
            .unwrap(),
        json!({"state":"deleted"})
    );
}

/// A vault that holds no key: nothing is sealed, and the head names the formats all the same.
pub(crate) struct NoKeys;

#[async_trait::async_trait]
impl crate::runner::closed::files::ClosedKeys for NoKeys {
    async fn load(
        &self,
        _: &thalamus_harness_archive::DeploymentKey,
        _: bool,
    ) -> Result<(), String> {
        Err("no key".into())
    }
}

/// The owner decides on the head that the refusal carries, so it is the one that a read gives,
/// with the members that are read apart from the rest.
#[tokio::test]
async fn release_expect_a_refusal_carries_the_whole_head() {
    let f = fixture();
    let folder = tempfile::tempdir().unwrap();
    f.runner
        .set_closed_files(crate::runner::closed::files::ClosedFiles::new(
            folder.path(),
            std::sync::Arc::new(NoKeys),
        ));
    let binding = owner();
    f.call(&binding, ops::SESSION_SEND, send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    let current = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert!(current["sealed_formats"].is_object(), "{current}");
    let mut stale = release_for(&current);
    stale["expect"]["incarnation"] = json!("stale");
    let refused = f
        .call(&binding, ops::SESSION_RELEASE, stale)
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::REVISION_CHANGED);
    assert_eq!(refused.detail, Some(json!({"head": current})));
}

#[tokio::test]
async fn release_expect_empty_head_strict_owner_and_repeated() {
    let f = fixture();
    let mut binding = owner();
    let stale = json!(ReleaseRequest::new().with_expect(ReleaseExpect::new("previous", 19)));
    assert_eq!(
        sample_release(&f, &binding, "on-absent", stale.clone())
            .await
            .unwrap(),
        json!({"state":"absent"})
    );

    f.call(
        &binding,
        HOST_START_EXTENSION,
        json!({"send_id":"open", "plan": worker_plan(),
        "model":{"provider":"anthropic","model":"claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.call(
        &binding,
        ops::SESSION_ADOPT,
        json!({"send_id":"adopt", "plan": worker_plan()}),
    )
    .await
    .unwrap();
    let empty = sample(&f, &binding, "on-empty-head", ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    let request = release_for(&empty);
    assert!(request["expect"].get("last_ordinal").is_none());

    for (name, broken) in [
        ("null-expect", json!({"expect":null})),
        (
            "missing-incarnation",
            json!({"expect":{"history_version":0}}),
        ),
        (
            "negative-version",
            json!({"expect":{"incarnation":"previous","history_version":-1}}),
        ),
        (
            "null-ordinal",
            json!({"expect":{"incarnation":"previous","history_version":0,"last_ordinal":null}}),
        ),
        (
            "nested-unknown",
            json!({"expect":{"incarnation":"previous","history_version":0,"ordinal":0}}),
        ),
    ] {
        let error = sample_release(&f, &binding, &format!("on-{name}"), broken)
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail, Some(json!({"field":"expect"})));
    }

    let mut scope_owner = binding_as("aft");
    let stamp = scope_owner.stamp.as_mut().unwrap();
    stamp.owner = scope_owner.principal.clone().unwrap();
    binding.stamp = scope_owner.stamp.clone();
    let error = sample_release(&f, &scope_owner, "on-wrong-owner", stale.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, errors::SCOPE_OWNER_MISMATCH);
    let mut unverified = binding.clone();
    unverified.principal = None;
    assert_eq!(
        sample_release(&f, &unverified, "on-unattested", request.clone())
            .await
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );

    let mut with_ordinal = request.clone();
    with_ordinal["expect"]["last_ordinal"] = json!(0);
    let changed = sample_release(&f, &binding, "on-ordinal-on-empty", with_ordinal)
        .await
        .unwrap_err();
    assert_eq!(changed.code, errors::REVISION_CHANGED);
    assert_eq!(changed.detail, Some(json!({"head":empty})));

    f.host.retirement_reader_ready.store(false, SeqCst);
    assert_eq!(
        sample_release(&f, &binding, "on-empty-pending", request)
            .await
            .unwrap(),
        json!({"state":"pending"})
    );
    assert_eq!(
        sample_release(&f, &scope_owner, "on-released-wrong-owner", stale.clone())
            .await
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
    assert_eq!(
        sample_release(&f, &binding, "on-repeat-pending", stale.clone())
            .await
            .unwrap(),
        json!({"state":"pending"})
    );
    f.host.retirement_reader_ready.store(true, SeqCst);
    assert_eq!(
        sample_release(&f, &binding, "on-repeat-deleted", stale.clone())
            .await
            .unwrap(),
        json!({"state":"deleted"})
    );
    assert_eq!(
        sample_release(&f, &binding, "on-deleted-absent", stale)
            .await
            .unwrap(),
        json!({"state":"absent"})
    );
}

#[tokio::test]
async fn release_expect_stale_does_not_observe_or_write() {
    let f = fixture();
    let mut binding = owner();
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    let reference = binding.session_ref().unwrap();
    let mut first = send("synthetic prompt", "first");
    first["retention_policy"] = json!(RetentionPolicy::new(Keep::days(1), 0, false, false));
    f.call(&binding, ops::SESSION_SEND, first).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "synthetic answer");
    f.observe(&reference).await;

    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.host.is_some());
    let model = session.host_model.as_ref().unwrap();
    f.host.model_inputs.lock().unwrap().insert(
        (model.provider.clone(), model.id.clone()),
        HeadInput::new("no"),
    );
    f.runner.model_inputs.lock().unwrap().clear();
    let current = head(&f, &binding).await;
    assert_eq!(current["input"], json!(HeadInput::new("no")));
    let mut request = release_for(&current);
    assert!(request["expect"]
        .as_object_mut()
        .unwrap()
        .remove("last_ordinal")
        .is_some());
    assert!(crate::agent_streams::is_agent_head(&session));
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let discards = || {
        conn.query_row(
            "SELECT count(*) FROM harness_runner_stream_discard WHERE session_ref=?1",
            [&reference],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(discards(), 0);
    let status = async || {
        f.call(
            &binding,
            ops::SESSION_SEND_STATUS,
            json!({"send_id":"first"}),
        )
        .await
        .unwrap()
    };
    let prior_status = status().await;

    // At the time of the refusal the policy is already due. Only a sweep or
    // an admitted release should run cleanup, and a release would also queue discard.
    f.clock.fetch_add(DAY_MS + 1, SeqCst);
    assert!(f.runner.expiry(&reference, &session).is_some());
    f.runner.model_inputs.lock().unwrap().clear();
    f.host.forbid_history_reads.store(true, SeqCst);
    *f.host.during_next_state.lock().unwrap() =
        Some(Box::new(|| panic!("release observed the host")));
    let writes = f.runner.write_sites_for_test();
    let error = sample_release(&f, &binding, "on-stale-due-and-cold", request)
        .await
        .unwrap_err();
    assert_eq!(error.code, errors::REVISION_CHANGED);
    let mut expected = current;
    expected["input"] = json!(HeadInput::new("unknown"));
    assert_eq!(error.detail, Some(json!({"head":expected})));
    let _: HeadMeta = serde_json::from_value(error.detail.unwrap()["head"].clone()).unwrap();
    assert!(f.runner.model_inputs.lock().unwrap().is_empty());
    assert_eq!(f.runner.write_sites_for_test(), writes);
    assert_eq!(
        json!(f.runner.session(&reference).unwrap().unwrap()),
        json!(session)
    );
    assert_eq!(status().await, prior_status);
    assert_eq!(discards(), 0);
    assert!(!f
        .runner
        .store
        .snapshot(&reference, |tx| tx.cleanup_started(&session.lineage))
        .unwrap());
    assert!(f.host.session(|host| !host.deleted));
}

#[tokio::test]
async fn release_expect_send_wins_while_release_waits_on_the_gate() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, ops::SESSION_SEND, send("first prompt", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    let old = sample(
        &f,
        &binding,
        "on-before-racing-send",
        ops::SESSION_HEAD,
        json!({}),
    )
    .await
    .unwrap();

    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, paused));
    f.call(
        &binding,
        ops::SESSION_SEND,
        send("winning prompt", "second"),
    )
    .await
    .unwrap();
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    // Reserve the next turn at the gate before release queues behind it. This
    // lets the fixture store the host's new input even if hand-over only left
    // its receipt, without letting release overtake the send.
    let mut observation_turn = std::pin::pin!(f.runner.send_gate(&reference));
    assert!(futures_util::poll!(&mut observation_turn).is_pending());
    let release = sample_release(&f, &binding, "on-raced-revision-changed", release_for(&old));
    let mut release = std::pin::pin!(release);
    assert!(
        futures_util::poll!(&mut release).is_pending(),
        "release skipped the in-flight send"
    );
    resume.send(()).unwrap();
    let observation_turn = tokio::time::timeout(WAIT, observation_turn).await.unwrap();
    let current = tokio::time::timeout(
        WAIT,
        sample(
            &f,
            &binding,
            "on-after-racing-send",
            ops::SESSION_HEAD,
            json!({}),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    drop(observation_turn);
    let stale = tokio::time::timeout(WAIT, release)
        .await
        .unwrap()
        .unwrap_err();
    assert_ne!(old["last_ordinal"], current["last_ordinal"]);
    assert_eq!(current["last_run_state"]["state"], "active");
    assert_eq!(
        stale.code,
        errors::REVISION_CHANGED,
        "stale takes precedence over active"
    );
    assert_eq!(stale.detail, Some(json!({"head":current})));
    assert!(current.get("released").is_none());
    assert_eq!(
        sample_release(&f, &binding, "on-active-unconditional", json!({}))
            .await
            .unwrap(),
        json!({"state":"pending"})
    );
}

#[tokio::test]
async fn release_expect_refuses_active_paused_and_queued_without_writes() {
    use crate::routing::{AccountPause, CapacityPause};

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, ops::SESSION_SEND, send("in progress", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let current = head(&f, &binding).await;
    let run_id = first["run_id"].as_str().unwrap();
    assert_eq!(current["last_run_state"]["state"], "active");
    let request = release_for(&current);

    let check = async |state: &str| {
        let writes = f.runner.write_sites_for_test();
        let before = f.runner.session(&reference).unwrap().unwrap();
        let refused = sample_release(&f, &binding, &format!("on-run-{state}"), request.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::RUN_ACTIVE);
        assert_eq!(refused.detail, Some(json!({"state":state})));
        assert_eq!(f.runner.write_sites_for_test(), writes);
        assert_eq!(
            json!(f.runner.session(&reference).unwrap().unwrap()),
            json!(before)
        );
    };
    check("active").await;
    f.runner.capacity_status(
        &reference,
        run_id,
        Some(AccountPause::Capacity(CapacityPause {
            since_ms: f.runner.now(),
            resets_at_ms: f.runner.now() + 10_000,
        })),
        Default::default(),
    );
    assert_eq!(
        head(&f, &binding).await["last_run_state"]["state"],
        "paused"
    );
    check("paused").await;
    f.runner
        .capacity_status(&reference, run_id, None, Default::default());

    let mut next = send("queued notice", "second");
    next["delivery"] = json!(["idle_start"]);
    let queued = f.call(&binding, ops::SESSION_SEND, next).await.unwrap();
    assert_eq!(queued["state"], "pending");
    let submission_id = queued["submission_id"].as_str().unwrap();
    f.handover_finished(&reference).await;
    // Model the durable boundary after the old turn ends but before the
    // delivery pass starts the accepted ordered send. No host poll can run
    // between this transition and the release in the fixture.
    {
        let _lock = f.runner.lock(&reference).await;
        f.runner
            .store
            .write(&reference, |tx| {
                let mut active = tx.run::<RunRecord>(run_id)?.unwrap();
                active.state = "cancelled".into();
                active.ended_at = Some(f.runner.now());
                tx.put_run_state(run_id, &active)?;
                assert!(tx.live_runs::<RunRecord>()?.is_empty());
                let queued = tx.live_sends::<SendRecord>()?;
                assert!(queued
                    .iter()
                    .any(|send| send.send_id == submission_id && send.delivery.is_empty()));
                Ok(())
            })
            .unwrap();
    }
    let params = json!({"send_id":"second"});
    let before = f
        .call(&binding, ops::SESSION_SEND_STATUS, params.clone())
        .await
        .unwrap();
    check("queued").await;
    assert_eq!(
        f.call(&binding, ops::SESSION_SEND_STATUS, params)
            .await
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn release_expect_distinguishes_pending_steer_from_final_reconciliation() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.host.delivered_steers.store(true, SeqCst);
    f.host.step_proven_landings.store(true, SeqCst);
    let first = f
        .call(&binding, ops::SESSION_SEND, send("in progress", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let request = release_for(&head(&f, &binding).await);
    let run_id = first["run_id"].as_str().unwrap();

    *f.host.inbox_next_steer.lock().unwrap() = true;
    let mut next = send("waiting steer", "second");
    next["delivery"] = json!(["steer", "idle_start"]);
    let queued = f.call(&binding, ops::SESSION_SEND, next).await.unwrap();
    assert_eq!(queued["state"], "pending");
    let submission_id = queued["submission_id"].as_str().unwrap();
    f.handover_finished(&reference).await;
    assert_eq!(f.host.session(|host| host.inbox.len()), 1);
    f.host.stop_turn(&f.host.only());

    // Stop at the durable run end, before another observation can requeue the
    // steer. Status and release use that boundary without polling the host.
    {
        let _lock = f.runner.lock(&reference).await;
        let selected = f
            .runner
            .store
            .write(&reference, |tx| {
                let mut active = tx.run::<RunRecord>(run_id)?.unwrap();
                active.state = "cancelled".into();
                active.ended_at = Some(f.runner.now());
                tx.put_run_state(run_id, &active)?;
                assert!(tx.live_runs::<RunRecord>()?.is_empty());
                tx.send::<SendRecord>(submission_id)
            })
            .unwrap()
            .unwrap();
        assert_eq!(selected.run_id, run_id);
        assert_eq!(selected.delivery, "steer");
        assert_eq!(selected.state, SendState::Accepted);
        assert!(f.runner.handed(&selected));
    }
    let params = json!({"send_id":"second"});
    let pending = f
        .call(&binding, ops::SESSION_SEND_STATUS, params.clone())
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    let writes = f.runner.write_sites_for_test();
    let refused = sample_release(
        &f,
        &binding,
        "on-selected-steer-pending-after-run-end",
        request.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, errors::RUN_ACTIVE);
    assert_eq!(refused.detail, Some(json!({"state":"queued"})));
    assert_eq!(f.runner.write_sites_for_test(), writes);

    // A final receipt can still be selected by the outstanding-send query for
    // reconciliation. It isn't an outstanding prompt and must not block release.
    {
        let _lock = f.runner.lock(&reference).await;
        f.runner
            .store
            .write(&reference, |tx| {
                let mut selected = tx.send::<SendRecord>(submission_id)?.unwrap();
                selected.delivered =
                    Some(Delivered::new(delivered_as::STEP).with_ref("synthetic-step"));
                selected.reconcile_deadline_ms = Some(f.runner.now() + 10_000);
                tx.put_send(submission_id, &selected)?;
                assert!(tx
                    .live_sends_on::<SendRecord>(&selected.lineage)?
                    .iter()
                    .any(|send| send.send_id == submission_id));
                Ok(())
            })
            .unwrap();
    }
    let final_reply = f
        .call(&binding, ops::SESSION_SEND_STATUS, params)
        .await
        .unwrap();
    assert_eq!(final_reply["state"], "finished");
    assert_eq!(final_reply["delivered"]["as"], "step");
    assert_eq!(
        f.call(&binding, ops::SESSION_RELEASE, request)
            .await
            .unwrap(),
        json!({"state":"deleted"})
    );
}

/// A backup is accepted exactly where the session will be streamed: for an agent's head,
/// and for any other session that asks, on every harness with streams. A session that is no
/// agent's head and doesn't ask isn't streamed, and says so.
#[tokio::test]
async fn a_backup_is_promised_exactly_where_the_session_is_streamed() {
    let asking = RetentionPolicy::new(Keep::forever(), 0, true, false);
    for profile in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        for (agent, asks) in [(true, true), (true, false), (false, true), (false, false)] {
            let f = fixture_for(profile);
            let mut binding = owner();
            binding.identity.harness = profile.to_owned();
            let stamp = binding.stamp.as_mut().unwrap();
            if agent {
                stamp.kind = subc_protocol::scope::ScopeKind::Head;
            }
            stamp.owner_authorized = true;
            stamp.attributes.agent_id = agent.then(|| "synthetic-agent".into());
            let mut first = send("synthetic prompt", "first");
            if asks {
                first["retention_policy"] = json!(asking);
            }
            f.call(&binding, ops::SESSION_SEND, first).await.unwrap();
            let head = head(&f, &binding).await;
            let streamed = agent || asks;
            assert_eq!(
                head["retention_policy"]["backup"], streamed,
                "{profile} {agent} {asks}: {head}"
            );
            let session = f.runner.session(&binding.session_ref().unwrap());
            let mut session = session.unwrap().unwrap();
            assert_eq!(crate::agent_streams::backs_up(&session), streamed);
            assert_eq!(
                crate::agent_streams::ends_with_its_session(&session),
                asks && !agent
            );
            session.expired_at = Some(1);
            assert!(!crate::agent_streams::backs_up(&session));
        }
    }
    // No source reads this harness's chats, so nobody is promised a backup of one.
    for head in [true, false] {
        let refusal = admit_policy(Some(&asking), None, None, "opencode", head).unwrap_err();
        assert_eq!(refusal.code, "backup_unsupported", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"reason": "message_bodies_not_backed_up"}))
        );
    }
}
