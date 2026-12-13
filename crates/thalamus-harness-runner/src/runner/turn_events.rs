//! Turn events for session-events v1 (`turn_started`, `turn_ended`), from the runner's
//! own run records: a run starting is a turn starting, and its end is the turn's end with
//! the run's outcome. The runner's record is definite, so every event is published as a
//! strong fact. A session whose harness has no v1 wire value publishes no turn events.
use super::SessionRecord;
use crate::session_events::Notice;
use serde_json::Value;
use thalamus_harness::contract::{
    AdapterEvent, AdapterEventKind, FactSource, Quality, SessionId, TurnId, TurnOutcome,
};
use thalamus_harness::session_events::{self as contract, Observation, SessionBinding};

/// The notices for the run events among `events`, which the transaction queued for
/// `session`. `log_seq` is where the transaction's events start in the session's event
/// log; each event's position below it keeps every notice's sequence unique and rising.
pub(super) fn notices(
    session: &SessionRecord,
    events: &[Value],
    log_seq: u64,
    now_ms: u64,
) -> Vec<Notice> {
    let Some(host) = &session.host else {
        return Vec::new();
    };
    // The session as the runner is bound to it, the session id the caller named, as every
    // llm-runner op and step hint names it: a reader computes it from what it already
    // holds. A worker session the runner created from a send has a host id of its own
    // that no reader is ever told, so a reference over that id couldn't be matched.
    let Some(binding) = SessionBinding::new(
        crate::runner_module(&session.harness),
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
            contract::from_adapter_event(&binding, &event, &observed).map(|event| {
                Notice::new(
                    &event,
                    session.launch.agent.clone(),
                    session.launch.scope.clone(),
                )
            })
        })
        .collect()
}

/// Positions reserved for one transaction's events in a notice's sequence: a write
/// queues a handful of events, far fewer than this.
const EVENTS_PER_WRITE: u64 = 4096;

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
        let notices = super::notices(&pi, &events, 7, 1_000);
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
            .subject_for("acme", crate::runner_module("pi"))
            .unwrap()
            .contains("thalamus-harness"));
        assert_eq!(notices[0].agent, pi.launch.agent);

        let opencode2 = session(HarnessIdentity::Opencode2).await;
        let notices = super::notices(&opencode2, &events, 7, 1_000);
        assert_eq!(body(&notices[0])["harness"], "opencode2");
        let omp = session(HarnessIdentity::Omp).await;
        assert!(super::notices(&omp, &events, 7, 1_000).is_empty());
    }

    /// A Pi head's turn events carry the session reference every reader computes for it,
    /// over the runner that hosts it, `thalamus-harness`.
    #[tokio::test]
    async fn a_pi_heads_turn_events_name_it_by_its_own_runner() {
        let mut pi = session(HarnessIdentity::Pi).await;
        pi.harness = "pi".into();
        let events = [json!({"event": "run_started", "run_id": "run_a"})];
        let notices = super::notices(&pi, &events, 7, 1_000);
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
        let notices = super::notices(&session, &events, 7, 1_000);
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
