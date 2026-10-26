use super::*;

type Fields = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<Fields>>>);

impl crate::test_tracing::Capture for Logs {
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != "runner" {
            return;
        }
        struct Visit<'a>(&'a mut Fields);
        impl tracing::field::Visit for Visit<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Fields::new();
        event.record(&mut Visit(&mut fields));
        if fields.get("reason").map(String::as_str) == Some("late_landing_proof_for_ended_run") {
            self.0.lock().unwrap().push(fields);
        }
    }
}

struct Pending {
    f: Fixture,
    run_id: String,
    submission: String,
    evidence: Step,
}

async fn pending(max_steps: bool) -> Pending {
    let f = fixture();
    let mut first = send("hello", "first");
    if max_steps {
        first["stop_when"] = json!({"max_steps":1});
    }
    let started = call(&f, "session.send", first).await;
    let run_id = started["run_id"].as_str().unwrap().to_owned();
    let parent = f.host.session(|host| {
        serde_json::from_str::<Value>(&host.rows[0]).unwrap()["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    batch(
        &f,
        vec![],
        vec![Step {
            live: Some(tool_message(&parent, false)),
            ..Default::default()
        }],
    )
    .await;
    let accepted = call(
        &f,
        "session.send",
        json!({"send_id":"late","prompt":"late reminder","delivery":["tool_result"]}),
    )
    .await;
    let submission = accepted["submission_id"].as_str().unwrap().to_owned();
    let proof_id = proof_for(&f, &submission);
    let open = f.runner.open(&key()).await.unwrap();
    assert_eq!(open.fields["pending_landings"][0]["id"], proof_id);
    let slot = open.fields["pending_landings"][0]["slot"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![proof_id.clone()],
            ..Default::default()
        }],
    )
    .await;
    let carrier = tool_message(&parent, true);
    f.host.push_raw(&carrier.to_string());
    batch(&f, vec![carrier], vec![]).await;
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    let owner = f
        .runner
        .store
        .snapshot(&key(), |tx| {
            Ok(tx.entry_by_mid(&lineage, "tool-step")?.unwrap().run_id)
        })
        .unwrap();
    assert_eq!(owner.as_deref(), Some(run_id.as_str()));
    let evidence = Step {
        included_through_mid: Some("tool-step".into()),
        landings: vec![AppliedLanding {
            id: proof_id,
            slot,
            mid: "tool-step".into(),
            part: 0,
            call_key: "tool-part".into(),
            rendered_sha256: format!("{:x}", sha2::Sha256::digest(b"\n\nlate reminder")),
            tag: None,
        }],
        ..Default::default()
    };
    Pending {
        f,
        run_id,
        submission,
        evidence,
    }
}

#[tokio::test]
async fn a_live_owner_accepts_the_same_landing_proof() {
    let p = pending(false).await;
    let before = frozen(&p).2;
    p.f.runner.batch(&key(), proof_batch(&p)).await.unwrap();
    let send: SendRecord =
        p.f.runner
            .store
            .snapshot(&key(), |tx| tx.send(&p.submission))
            .unwrap()
            .unwrap();
    let delivered = send.delivered.unwrap();
    assert_eq!(delivered.r#as, "step");
    assert_eq!(delivered.r#ref.as_deref(), Some("tool-part"));
    assert_eq!(frozen(&p).2, before + 1);
    assert_eq!(p.f.runner.recovery_status()["late_landing_proofs"], 0);
}

fn proof_batch(p: &Pending) -> Batch {
    Batch {
        lineage: p.f.runner.session(&key()).unwrap().unwrap().lineage,
        base: None,
        messages: vec![],
        steps: vec![serde_json::from_value(serde_json::to_value(&p.evidence).unwrap()).unwrap()],
        refusal: None,
        resync: None,
    }
}

fn frozen(p: &Pending) -> (String, String, u64) {
    let lineage = p.f.runner.session(&key()).unwrap().unwrap().lineage;
    p.f.runner
        .store
        .snapshot(&key(), |tx| {
            let run: RunRecord = tx.run_state(&p.run_id)?.unwrap();
            let send: SendRecord = tx.send(&p.submission)?.unwrap();
            Ok((
                serde_json::to_string(&run).unwrap(),
                serde_json::to_string(&send).unwrap(),
                tx.entry_catalog(&lineage)?.entry_count,
            ))
        })
        .unwrap()
}

async fn assert_ignored(p: &Pending, known_lateness: bool) {
    let before = frozen(p);
    let rows = p.f.host.session(|host| host.rows.clone());
    let requests = p.f.host.session(|host| host.model_requests);
    let logs = Logs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    p.f.runner.batch(&key(), proof_batch(p)).await.unwrap();
    assert_eq!(frozen(p), before, "a late proof rewrote a terminal answer");
    assert_eq!(p.f.host.session(|host| host.rows.clone()), rows);
    assert_eq!(p.f.host.session(|host| host.model_requests), requests);
    assert_eq!(p.f.runner.recovery_status()["late_landing_proofs"], 1);
    let captured = logs.0.lock().unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0]["session"], key());
    assert_eq!(captured[0]["run"], p.run_id);
    assert_eq!(captured[0]["send_id"], p.submission);
    assert_eq!(captured[0]["late_ms_known"], known_lateness.to_string());
    if known_lateness {
        assert_eq!(captured[0]["late_ms"], "17");
    } else {
        assert!(!captured[0].contains_key("late_ms"));
    }
}

#[tokio::test]
async fn idle_backstop_rejects_a_valid_late_landing_proof() {
    let p = pending(false).await;
    let host = p.f.host.only();
    p.f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .busy = false;
    p.f.runner.sweep().await;
    p.f.clock.fetch_add(300_001, Ordering::SeqCst);
    let reference = key();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, released) = tokio::sync::oneshot::channel();
    *p.f.host.pause_next_stop.lock().unwrap() = Some((entered, released));
    let runner = p.f.runner.clone();
    let observation_ref = reference.clone();
    let observation = tokio::spawn(async move { runner.observe(&observation_ref).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("idle backstop did not reach host shutdown")
        .unwrap();
    let before = frozen(&p);
    let runner = p.f.runner.clone();
    let batch = proof_batch(&p);
    let queued = tokio::spawn(async move { runner.batch(&reference, batch).await });
    assert_eq!(queued.await.unwrap().unwrap_err(), "host_parked");
    assert_eq!(frozen(&p), before);
    resume.send(()).unwrap();
    observation.await.unwrap();
    let ended: RunRecord =
        p.f.runner
            .store
            .snapshot(&key(), |tx| tx.run_state(&p.run_id))
            .unwrap()
            .unwrap();
    assert_eq!(ended.state, "interrupted");
    assert_eq!(ended.reason.as_deref(), Some("host_exited"));
    let before = frozen(&p);
    assert_eq!(
        p.f.runner.batch(&key(), proof_batch(&p)).await.unwrap_err(),
        "host_parked"
    );
    assert_eq!(frozen(&p), before);
    assert_eq!(p.f.runner.recovery_status()["late_landing_proofs"], 0);
    {
        let mut guard = Some(p.f.runner.lock(&key()).await);
        p.f.runner.awaken_guarded(&key(), &mut guard).await.unwrap();
    }
    p.f.clock.fetch_add(17, Ordering::SeqCst);
    assert_ignored(&p, true).await;
}

#[tokio::test]
async fn max_steps_rejects_a_valid_late_landing_proof() {
    let p = pending(true).await;
    let ended: RunRecord =
        p.f.runner
            .store
            .snapshot(&key(), |tx| tx.run_state(&p.run_id))
            .unwrap()
            .unwrap();
    assert_eq!(ended.state, "max_steps");
    p.f.clock.fetch_add(17, Ordering::SeqCst);
    assert_ignored(&p, true).await;
}

#[tokio::test]
async fn terminal_send_statuses_never_become_delivered_from_a_late_proof() {
    for state in [
        SendState::Retracted,
        SendState::Superseded,
        SendState::Expired,
        SendState::Accepted,
    ] {
        let p = pending(false).await;
        // Keep the prompt and matching digest so terminal-status rejection is
        // exercised with a valid proof rather than missing input.
        p.f.runner
            .store
            .write(&key(), |tx| {
                let mut send: SendRecord = tx.send(&p.submission)?.unwrap();
                send.state = state.clone();
                if state == SendState::Accepted {
                    send.delivered = Some(Delivered::new("unknown"));
                    send.reconcile_deadline_ms = None;
                }
                if state == SendState::Expired {
                    send.ordered.as_mut().unwrap().expires_at_ms = Some(p.f.runner.now() - 17);
                }
                tx.put_send(&p.submission, &send)
            })
            .unwrap();
        assert_ignored(&p, state == SendState::Expired).await;
    }
}
