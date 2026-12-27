//! Turn events for session-events v1 (`turn_started`, `turn_ended`), from the runner's
//! own run records: a run starting is a turn starting, and its end is the turn's end with
//! the run's outcome. The runner's record is definite, so every event is published as a
//! strong fact. A session whose harness has no v1 wire value publishes no turn events.
use super::{RunRecord, SessionRecord};
use crate::session_events::Notice;
use serde_json::Value;
use thalamus_harness::contract::{
    AdapterEvent, AdapterEventKind, FactSource, Quality, SessionId, TurnId, TurnOutcome,
};
use thalamus_harness::session_events::{self as contract, Observation, SessionBinding};

/// Set to `false` while a reader still rejects the new turn-end references as unknown fields.
const RUN_REFERENCES: bool = true;

/// The notices for the run events among `events`, which the transaction queued for
/// `session`. `log_seq` is where the transaction's events start in the session's event
/// log; each event's position below it keeps every notice's sequence unique and rising.
pub fn notices(
    session: &SessionRecord,
    events: &[Value],
    log_seq: u64,
    now_ms: u64,
    run_record: impl FnMut(&str) -> Option<RunRecord>,
) -> Vec<Notice> {
    notices_with_references(session, events, log_seq, now_ms, RUN_REFERENCES, run_record)
}

fn notices_with_references(
    session: &SessionRecord,
    events: &[Value],
    log_seq: u64,
    now_ms: u64,
    references: bool,
    mut run_record: impl FnMut(&str) -> Option<RunRecord>,
) -> Vec<Notice> {
    let Some(host) = &session.host else {
        return Vec::new();
    };
    // The session as the runner is bound to it, the session id the caller named, as every
    // llm-runner op and step hint names it: a reader computes it from what it already
    // holds. A worker session the runner created from a send has a host id of its own
    // that no reader is ever told, so a reference over that id couldn't be matched.
    let Some(binding) = SessionBinding::new(
        crate::MODULE_ID,
        host.host.harness,
        &session.session,
        scope(session),
    ) else {
        return Vec::new();
    };
    events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            let run_id = event["run_id"].as_str()?;
            let turn_id = TurnId(run_id.to_owned());
            let (kind, outcome) = match event["event"].as_str()? {
                "run_started" => (AdapterEventKind::TurnStarted { turn_id }, None),
                "run_ended" => {
                    let outcome = match event["state"].as_str()? {
                        "completed" => TurnOutcome::Succeeded,
                        "cancelled" | "interrupted" => TurnOutcome::Interrupted,
                        _ => TurnOutcome::Failed,
                    };
                    (
                        AdapterEventKind::TurnEnded { turn_id, outcome },
                        Some(outcome),
                    )
                }
                _ => return None,
            };
            let event = AdapterEvent {
                session: SessionId(session.session.clone()),
                sequence: log_seq * EVENTS_PER_WRITE + index as u64,
                quality: Quality::Strong,
                source: FactSource::Protocol,
                kind,
            };
            let observed = Observation {
                at_ms: now_ms,
                reconciled_outcome: outcome,
                ..Observation::default()
            };
            contract::from_adapter_event(&binding, &event, &observed).map(|mut event| {
                let mut causes = None;
                if let (true, contract::SessionEvent::TurnEnded(ended)) = (references, &mut event) {
                    ended.session = Some(session.session.clone());
                    if let Some(run) = run_record(run_id) {
                        // The event is kept by every module that follows it, so it never names
                        // a folder. Who may read the run gets the cause from its answers.
                        causes = super::causes::run_event_causes(&run)
                            .filter(|list| !names_a_folder(list))
                            .cloned();
                        ended.start_message = run.start_message;
                        ended.first_reply = run.first_reply.filter(|mid| {
                            cortexkit_role_llm_runner::step_events::valid_message_id(mid)
                        });
                    }
                }
                Notice::new(
                    &event,
                    session.launch.agent.clone(),
                    session.launch.scope.clone(),
                )
                .with_causes(causes)
                .of_run(run_id)
            })
        })
        .collect()
}

fn names_a_folder(causes: &Value) -> bool {
    let mut entries = causes.as_array().into_iter().flatten();
    entries.any(|entry| !entry["values"]["folder"].is_null())
}

/// Build just the lifecycle bodies for the legacy payer sample, without run records.
#[cfg(any(test, feature = "test-seams"))]
pub fn notices_without_run_records(
    session: &SessionRecord,
    events: &[Value],
    log_seq: u64,
    now_ms: u64,
) -> Vec<Notice> {
    notices_with_references(session, events, log_seq, now_ms, false, |_| None)
}

/// Positions reserved for one transaction's events in a notice's sequence: a write
/// queues a handful of events, far fewer than this.
const EVENTS_PER_WRITE: u64 = 4096;

/// The run whose start or end the turn event `body` tells, from the session's event log, or
/// from its send records once that log is erased. For a notice that was stored and is read
/// back, because its row names no run.
pub(crate) fn run_of(
    conn: &rusqlite::Connection,
    session_ref: &str,
    body: &str,
) -> rusqlite::Result<Option<String>> {
    let Ok(body) = serde_json::from_str::<Value>(body) else {
        return Ok(None);
    };
    let (Some(seq), Some(turn_id), Ok(session)) = (
        body["seq"].as_u64(),
        body["turn_id"].as_str(),
        contract::SessionRef::try_from(session_ref),
    ) else {
        return Ok(None);
    };
    let told = |mut named: rusqlite::Rows<'_>| -> rusqlite::Result<Option<String>> {
        while let Some(row) = named.next()? {
            let Some(run_id) = row.get::<_, Option<String>>(0)? else {
                continue;
            };
            if contract::TurnToken::derive(&session, &run_id).as_str() == turn_id {
                return Ok(Some(run_id));
            }
        }
        Ok(None)
    };
    // Any event of that write can name the run. Its own place isn't the one that `seq` gives
    // when the write added others, such as the end of a call that a stop cut off.
    let mut events = conn.prepare_cached(
        "SELECT json_extract(event,'$.run_id') FROM harness_runner_event WHERE session_ref=?1 AND wal_seq=?2",
    )?;
    let write = (seq / EVENTS_PER_WRITE) as i64;
    let logged = told(events.query(rusqlite::params![session_ref, write])?)?;
    if logged.is_some() {
        return Ok(logged);
    }
    // Erasing a chat empties its event log but keeps its sends, without their words, and
    // each names the run it went into. A run that no send started or joined is lost.
    let mut sends = conn.prepare_cached(
        "SELECT json_extract(record,'$.run_id') FROM harness_runner_send WHERE session_ref=?1",
    )?;
    let sent = told(sends.query([session_ref])?)?;
    Ok(sent)
}

/// The session's scope as v1 names it: owner, reference and epoch. When v1 can't
/// represent the session's scope (its owner isn't a module), the event is unscoped.
fn scope(session: &SessionRecord) -> Option<contract::Scope> {
    let scope = session.launch.scope.as_ref()?;
    let subc_protocol::Principal::Reserved { module_id } = &scope.owner else {
        return None;
    };
    contract::Scope::new(
        &format!("reserved:{module_id}"),
        &scope.scope_ref,
        scope.epoch,
    )
    .ok()
}

#[cfg(test)]
mod tests {
    use super::super::stand_in::{fixture, owner};
    use super::super::store::{entries::EntryInput, entries::SourceCheckpoint, Tx};
    use super::notices_without_run_records as notices;
    use super::RunRecord;
    use crate::session_events::Publisher;
    use serde_json::{json, Value};
    use thalamus_harness::contract::HarnessIdentity;

    async fn session(harness: HarnessIdentity) -> super::SessionRecord {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "hi", "send_id": "s1"}),
        )
        .await
        .unwrap();
        let mut record = f
            .runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        record.host.as_mut().unwrap().host.harness = harness;
        record
    }

    fn body(notice: &crate::session_events::Notice) -> Value {
        serde_json::from_str(&notice.body).unwrap()
    }

    fn append(
        tx: &Tx<'_>,
        profile: &str,
        run: &RunRecord,
        mid: &str,
        role: &str,
        row: &Value,
    ) -> rusqlite::Result<()> {
        let digest = cortexkit_role_llm_runner::content_digest::content_digest(row);
        tx.append_entries_as(
            profile,
            &run.lineage,
            &[EntryInput {
                mid,
                raw: &row.to_string(),
                written_at: 20,
                role,
                parent_mid: None,
                origin: "host",
                host_semantic_digest: &digest,
                entry_digest: &digest,
                run_id: Some(&run.run_id),
                delivered_as: None,
                anchor_mid: None,
                tag_rendered: false,
            }],
            SourceCheckpoint::default(),
        )?;
        Ok(())
    }

    async fn references_case(
        harness: HarnessIdentity,
        start: bool,
        replies: &[(&str, bool)],
        expected_first: Option<&str>,
    ) {
        let (name, profile, start_mid) = match harness {
            HarnessIdentity::Opencode2 => (
                "opencode2",
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                "msg_user_start",
            ),
            HarnessIdentity::Pi => ("pi", crate::compaction::PI_SERIALIZER_PROFILE, "fe421000"),
            HarnessIdentity::ClaudeCode => (
                "claude-code",
                crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                "186a2290-7de1-41c5-9fef-68efbda384f9",
            ),
            _ => unreachable!(),
        };
        let f = fixture();
        let sent = f
            .call(
                &owner(),
                "session.send",
                json!({"prompt":"hi","send_id":"reference-send"}),
            )
            .await
            .unwrap();
        let key = owner().session_ref().unwrap();
        let id = sent["run_id"].as_str().unwrap();
        let mut session = f.runner.session(&key).unwrap().unwrap();
        session.host.as_mut().unwrap().host.harness = harness;
        session.harness = name.into();
        let publisher =
            Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
        f.runner.set_step_publisher(publisher.clone());
        f.runner.store.write(&key, |tx| {
            tx.put_session(&session, 1)?;
            let mut run: RunRecord = tx.run_state(id)?.unwrap();
            if start {
                let row = match harness {
                    HarnessIdentity::Opencode2 => json!({"id":start_mid,"type":"user","content":[]}),
                    HarnessIdentity::Pi => json!({"id":start_mid,"type":"message","message":{"role":"user","content":[]}}),
                    _ => json!({"role":"user","content":[]}),
                };
                append(tx, profile, &run, start_mid, "user", &row)?;
            }
            run.start_message = start.then(|| start_mid.into());
            for &(mid, errored) in replies {
                let row = match harness {
                    HarnessIdentity::Opencode2 => json!({"id":mid,"type":"assistant","time":{"created":10,"completed":20},"content":[]}),
                    HarnessIdentity::Pi => json!({"id":mid,"type":"message","live_id":"live-reply-not-in-journal",
                        "timestamp":"2026-11-04T10:15:41.765Z","message":{"role":"assistant",
                        "provider":"probe","model":"probe","timestamp":10,"content":[],
                        "stopReason":if errored {"error"} else {"stop"}}}),
                    _ => json!({"role":"assistant","content":[]}),
                };
                append(tx, profile, &run, mid, "assistant", &row)?;
            }
            // The ending writer can still hold the run from before the step was stored.
            assert!(run.first_reply.is_none());
            run.state = if expected_first.is_some() { "completed" } else { "error" }.into();
            tx.put_run_state(id, &run)?;
            tx.event(json!({"event":"run_ended","run_id":id,"state":run.state}));
            Ok(())
        }).unwrap();
        let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(notice) = publisher
                    .pending_for_test(0)
                    .await
                    .into_iter()
                    .find(|notice| notice.event_name == "turn_ended")
                {
                    break body(&notice);
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("turn_ended was not published");
        assert_eq!(ended["session"], session.session);
        assert_ne!(ended["session"], ended["session_ref"]);
        assert_eq!(
            ended.get("start_message"),
            start.then(|| json!(start_mid)).as_ref(),
            "{ended}"
        );
        assert_eq!(
            ended.get("first_reply"),
            expected_first.map(|mid| json!(mid)).as_ref(),
            "{ended}"
        );
    }

    #[tokio::test]
    async fn opencode2_turn_end_names_its_first_reply_and_start() {
        references_case(
            HarnessIdentity::Opencode2,
            true,
            &[("msg_first", false), ("msg_final", false)],
            Some("msg_first"),
        )
        .await;
        references_case(
            HarnessIdentity::Opencode2,
            false,
            &[("msg_unprompted", false)],
            Some("msg_unprompted"),
        )
        .await;
    }

    #[tokio::test]
    async fn pi_turn_end_names_the_journal_id_and_skips_error_placeholders() {
        references_case(
            HarnessIdentity::Pi,
            true,
            &[("ed8c0021", false)],
            Some("ed8c0021"),
        )
        .await;
        references_case(HarnessIdentity::Pi, true, &[("ed8c0022", true)], None).await;
        references_case(
            HarnessIdentity::Pi,
            true,
            &[("ed8c0022", true), ("ed8c0023", false)],
            Some("ed8c0023"),
        )
        .await;
    }

    #[tokio::test]
    async fn claude_code_turn_end_uses_the_stored_mid_and_omits_a_missing_reply() {
        references_case(
            HarnessIdentity::ClaudeCode,
            true,
            &[("msg_01YxGBGqW", false)],
            Some("msg_01YxGBGqW"),
        )
        .await;
        references_case(HarnessIdentity::ClaudeCode, true, &[], None).await;
    }

    /// A run's start and end are a turn's, with the run's outcome; Pi heads publish
    /// them under this module, naming harness `pi`, and OpenCode 2 heads name harness
    /// `opencode2`. A session whose harness has no name in the turn-event format (Oh My
    /// Pi) publishes none.
    #[tokio::test]
    async fn a_runs_start_and_end_are_its_turns_and_unnamed_harnesses_publish_none() {
        let pi = session(HarnessIdentity::Pi).await;
        let events = [
            json!({"event": "run_started", "run_id": "run_a"}),
            json!({"event": "message", "mid": "m1"}),
            json!({"event": "run_ended", "run_id": "run_a", "state": "completed"}),
            json!({"event": "run_ended", "run_id": "run_b", "state": "error"}),
            json!({"event": "run_ended", "run_id": "run_c", "state": "cancelled"}),
        ];
        let notices = notices(&pi, &events, 7, 1_000);
        let names: Vec<_> = notices.iter().map(|n| n.event_name.as_str()).collect();
        assert_eq!(
            names,
            ["turn_started", "turn_ended", "turn_ended", "turn_ended"]
        );
        let bodies: Vec<Value> = notices.iter().map(body).collect();
        assert_eq!(bodies[0]["harness"], "pi");
        assert_eq!(bodies[0]["quality"], "strong");
        assert_eq!(
            bodies[0]["turn_id"], bodies[1]["turn_id"],
            "one turn per run"
        );
        assert_eq!(bodies[1]["outcome"], "completed", "{}", bodies[1]);
        assert_eq!(bodies[2]["outcome"], "failed", "{}", bodies[2]);
        assert_eq!(bodies[2]["error_class"], "unknown", "{}", bodies[2]);
        assert_eq!(bodies[3]["outcome"], "stopped", "{}", bodies[3]);
        let seqs: Vec<u64> = bodies.iter().map(|b| b["seq"].as_u64().unwrap()).collect();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{seqs:?}");
        assert!(notices[1]
            .subject_for("acme", crate::MODULE_ID)
            .unwrap()
            .contains("thalamus-harness"));
        assert_eq!(notices[0].agent, pi.launch.agent);

        let opencode2 = session(HarnessIdentity::Opencode2).await;
        let opencode2_notices = super::notices_without_run_records(&opencode2, &events, 7, 1_000);
        assert_eq!(body(&opencode2_notices[0])["harness"], "opencode2");
        let omp = session(HarnessIdentity::Omp).await;
        assert!(super::notices_without_run_records(&omp, &events, 7, 1_000).is_empty());
    }

    #[tokio::test]
    async fn antigravity_turn_notices_carry_the_bound_scope() {
        let mut session = session(HarnessIdentity::Antigravity).await;
        session.harness = "antigravity".into();
        session.session = "antigravity-demo".into();
        let events = [
            json!({"event": "run_started", "run_id": "demo-run"}),
            json!({"event": "run_ended", "run_id": "demo-run", "state": "completed"}),
        ];
        let notices = super::notices(&session, &events, 1, 1_000, |_| None);
        let [started, ended] = notices.as_slice() else {
            panic!("a run should publish exactly one start and one end");
        };
        assert_eq!(started.event_name, "turn_started");
        assert_eq!(ended.event_name, "turn_ended");
        for notice in &notices {
            let body = body(notice);
            assert_eq!(body["harness"], "antigravity");
            assert_eq!(body["scope"]["owner"], "reserved:prefrontal-core");
            assert_eq!(body["scope"]["ref"], "agent-scope");
            assert_eq!(body["scope"]["epoch"], 1);
        }
        assert_eq!(body(started)["turn_id"], body(ended)["turn_id"]);
        assert_eq!(body(ended)["session"], session.session);
        if let Some(output) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_SURFACES_V2") {
            let output = std::path::PathBuf::from(output);
            std::fs::write(output.join("session-turn-started.json"), &started.body).unwrap();
            std::fs::write(output.join("session-turn-ended.json"), &ended.body).unwrap();
        }
    }

    /// A Pi head's turn events carry the session reference every reader computes for it,
    /// over the runner that hosts it, `thalamus-harness`.
    #[tokio::test]
    async fn a_pi_heads_turn_events_name_it_by_its_own_runner() {
        let mut pi = session(HarnessIdentity::Pi).await;
        pi.harness = "pi".into();
        let events = [json!({"event": "run_started", "run_id": "run_a"})];
        let notices = notices(&pi, &events, 7, 1_000);
        assert_eq!(
            notices[0].session_ref,
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: "thalamus-harness",
                harness: "pi",
                session: &pi.session,
            })
        );
    }

    /// A session the runner created from a send runs on a host session of its own id, which
    /// no reader is told. Its turn events name it by the reference its caller holds, the
    /// runner's, so the caller can match its runs' ends.
    #[tokio::test]
    async fn a_created_sessions_turn_events_carry_the_reference_its_caller_holds() {
        let session = session(HarnessIdentity::Opencode2).await;
        let native = &session.host.as_ref().unwrap().native_id.0;
        assert_ne!(
            native, &session.session,
            "the host's id must differ for this case"
        );
        let events = [
            json!({"event": "run_started", "run_id": "run_a"}),
            json!({"event": "run_ended", "run_id": "run_a", "state": "completed"}),
        ];
        let notices = notices(&session, &events, 7, 1_000);
        assert_eq!(notices.len(), 2);
        for notice in &notices {
            assert_eq!(notice.session_ref, owner().session_ref().unwrap());
            assert_eq!(body(notice)["session_ref"], owner().session_ref().unwrap());
        }
    }

    /// The runner's own writes queue the turn's start on the publisher once the run is
    /// recorded: nothing reaches the publisher before the transaction commits.
    #[tokio::test]
    async fn a_committed_run_start_reaches_the_publisher() {
        let f = fixture();
        let publisher =
            Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
        f.runner.set_step_publisher(publisher.clone());
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "hi", "send_id": "s1"}),
        )
        .await
        .unwrap();
        // The run starts once the host reports the prompt stored.
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.observe(&owner().session_ref().unwrap()).await;
        let queued = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            publisher.pending_for_test(1),
        )
        .await
        .expect("no turn event reached the publisher");
        assert_eq!(queued[0].event_name, "turn_started", "{queued:?}");
    }
}
