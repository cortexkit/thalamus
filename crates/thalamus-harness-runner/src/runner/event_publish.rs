//! The order a committed write's session-event notices go to the publisher in: the order
//! the session's event log stores the events they come from.
use crate::session_events::Notice;
use serde_json::Value;
use thalamus_harness::session_events::{SessionRef, TurnToken};

/// The notices of one write in the order they are stored and queued: `turns`, the notices
/// of the run starts and ends the write logged, in the order it logged them
/// (`turn_events::notices` keeps that order), and `hints`, its step hints.
///
/// The bus publishes in queue order, and a listener that follows one busy flag takes the
/// last turn notice it saw as the session's state: busy after a start, idle after an
/// end. One write can end a run and start the next, when a send waiting behind a turn
/// starts as that turn ends; the log has the first run's end ahead of the next run's
/// start, and so must the queue, or the listener shows the session idle while the next
/// run works. A step hint belongs to a run that has started and not yet ended: it goes
/// just before its run's end when this write logged that end, and after every turn
/// notice otherwise.
pub(super) fn order(turns: Vec<Notice>, mut hints: Vec<Notice>) -> Vec<Notice> {
    hints.sort_by_key(Notice::step_position);
    let mut ordered = Vec::with_capacity(turns.len() + hints.len());
    for turn in turns {
        if turn.event_name == "turn_ended" {
            let (steps, later): (Vec<_>, Vec<_>) =
                hints.into_iter().partition(|hint| ends_run_of(&turn, hint));
            hints = later;
            ordered.extend(steps);
        }
        ordered.push(turn);
    }
    ordered.extend(hints);
    ordered
}

/// Whether `turn`, a `turn_ended` notice, ends the run step hint `hint` belongs to. A turn
/// notice names its run only by its `turn_id`, which hashes the session reference with
/// the run id; a step hint names the run id itself.
fn ends_run_of(turn: &Notice, hint: &Notice) -> bool {
    let field = |body: &str, name: &str| {
        serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|body| body[name].as_str().map(str::to_owned))
    };
    let (Some(turn_id), Some(run_id), Ok(session)) = (
        field(&turn.body, "turn_id"),
        field(&hint.body, "run_id"),
        SessionRef::try_from(turn.session_ref.as_str()),
    ) else {
        return false;
    };
    hint.session_ref == turn.session_ref && TurnToken::derive(&session, &run_id).as_str() == turn_id
}

#[cfg(test)]
mod tests {
    use super::super::stand_in::{fixture, owner};
    use super::super::tests::send;
    use crate::session_events::{Notice, Publisher};
    use serde_json::{json, Value};

    /// When a turn ends and the runner starts the send held behind it, the publisher
    /// holds the first turn's end before the next turn's start, as the event log does.
    /// A listener that follows one busy flag from these notices must end up busy with
    /// the new turn, and every notice's `seq` must rise in queue order.
    #[tokio::test]
    async fn a_turns_end_reaches_the_publisher_before_the_next_turns_start() {
        let f = fixture();
        let publisher =
            Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
        f.runner.set_step_publisher(publisher.clone());
        f.call(&owner(), "session.send", send("hello", "a"))
            .await
            .unwrap();
        // The runner holds the next prompt until the running turn ends.
        let queued = f
            .call(&owner(), "session.send", send("then", "b"))
            .await
            .unwrap();
        assert_eq!(queued["state"], "pending", "{queued}");
        assert!(queued["submission_id"].is_string(), "{queued}");
        assert!(queued.get("run_id").is_none(), "{queued}");
        f.host.answer(&f.host.only(), "first done");
        let reference = owner().session_ref().unwrap();
        f.observe(&reference).await;
        f.observe(&reference).await;
        let next = f
            .call(&owner(), "session.send_status", json!({"send_id": "b"}))
            .await
            .unwrap();
        assert_eq!(next["state"], "active", "{next}");
        assert!(next["run_id"].is_string(), "{next}");
        // Every write above has committed and queued its notices; nothing publishes them.
        let queue = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            publisher.pending_for_test(3),
        )
        .await
        .expect("the turn notices did not reach the publisher");
        // Each names its run, also when it is read back from the store after a restart.
        let runs = |notices: &[Notice]| -> std::collections::BTreeMap<String, String> {
            notices
                .iter()
                .filter(|notice| {
                    crate::session_events::TURN_EVENTS.contains(&notice.event_name.as_str())
                })
                .map(|notice| {
                    let run = &notice.headers()[crate::session_events::RUN_HEADER];
                    (notice.event_key.clone(), run.clone())
                })
                .collect()
        };
        let named = runs(&queue);
        assert_eq!(named.len(), 3, "{named:?}");
        let next_run = next["run_id"].as_str().unwrap();
        assert_eq!(named.values().filter(|run| *run == next_run).count(), 1);
        let restarted =
            Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
        assert_eq!(runs(&restarted.pending_for_test(3).await), named);
        let turns: Vec<(String, Value)> = queue
            .iter()
            .filter(|notice| {
                crate::session_events::TURN_EVENTS.contains(&notice.event_name.as_str())
            })
            .map(|notice| {
                let body: Value = serde_json::from_str(&notice.body).unwrap();
                (notice.event_name.clone(), body)
            })
            .collect();
        let shown: Vec<_> = turns
            .iter()
            .map(|(name, body)| format!("{name} {} seq {}", body["turn_id"], body["seq"]))
            .collect();
        let first_turn = &turns
            .iter()
            .find(|(name, _)| name == "turn_started")
            .unwrap_or_else(|| panic!("no turn started: {shown:?}"))
            .1["turn_id"];
        let at = |wanted: &dyn Fn(&str, &Value) -> bool| {
            turns
                .iter()
                .position(|(name, body)| wanted(name, &body["turn_id"]))
                .unwrap_or_else(|| panic!("notice missing: {shown:?}"))
        };
        let first_ended = at(&|name, turn| name == "turn_ended" && turn == first_turn);
        let next_started = at(&|name, turn| name == "turn_started" && turn != first_turn);
        assert!(first_ended < next_started, "{shown:?}");
        let seqs: Vec<u64> = turns
            .iter()
            .map(|(_, body)| body["seq"].as_u64().unwrap())
            .collect();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{shown:?}");
        let mut busy = false;
        for (name, _) in &turns {
            busy = name == "turn_started";
        }
        assert!(busy, "a one-flag follower ends idle: {shown:?}");
    }

    /// Turn notices that the memory queue had no room for wait in the store, whose rows name
    /// no run. They still name their runs when their chat is erased before they go out.
    #[tokio::test]
    async fn waiting_turn_notices_name_their_runs_after_their_chat_is_erased() {
        #[derive(Default)]
        struct Sent(std::sync::Mutex<Vec<Notice>>);
        #[async_trait::async_trait]
        impl crate::session_events::Bus for Sent {
            async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
                self.0.lock().unwrap().push(notice.clone());
                Ok(())
            }
        }
        let f = fixture();
        let publisher = std::sync::Arc::new(crate::session_events::tests::small_publisher(
            f.store.clone(),
            1,
        ));
        f.runner.set_step_publisher(publisher.clone());
        for (prompt, id) in [("hello", "a"), ("then", "b")] {
            f.call(&owner(), "session.send", send(prompt, id))
                .await
                .unwrap();
        }
        f.host.answer(&f.host.only(), "first done");
        let reference = owner().session_ref().unwrap();
        f.observe(&reference).await;
        f.observe(&reference).await;
        let run = |id: &str| -> String {
            let id = json!(["prefrontal-core", id]).to_string();
            let sent = f.runner.store.read(&reference, |tx| tx.send::<Value>(&id));
            sent.unwrap().unwrap()["run_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let (first, next) = (run("a"), run("b"));
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        f.runner
            .retire(&reference, &mut session, f.runner.now())
            .unwrap();

        let bus = Sent::default();
        for _ in 0..10 {
            publisher.flush_one(&bus).await;
        }
        let told: Vec<_> = bus
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|notice| {
                crate::session_events::TURN_EVENTS.contains(&notice.event_name.as_str())
            })
            .map(|notice| (notice.event_name.clone(), notice.run_id.clone()))
            .collect();
        assert_eq!(
            told,
            [
                ("turn_started".to_owned(), Some(first.clone())),
                ("turn_ended".to_owned(), Some(first)),
                ("turn_started".to_owned(), Some(next)),
            ]
        );
    }

    /// A turn notice for run `run` of one OpenCode 2 session.
    fn turn(kind: &str, run: &str, sequence: u64) -> Notice {
        use thalamus_harness::contract::{
            AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality, SessionId,
            TurnId, TurnOutcome,
        };
        use thalamus_harness::session_events::{self as contract, Observation, SessionBinding};
        let binding =
            SessionBinding::new(crate::MODULE_ID, HarnessIdentity::Opencode2, "native", None)
                .unwrap();
        let turn_id = TurnId(run.into());
        let kind = match kind {
            "turn_started" => AdapterEventKind::TurnStarted { turn_id },
            _ => AdapterEventKind::TurnEnded {
                turn_id,
                outcome: TurnOutcome::Succeeded,
            },
        };
        let event = AdapterEvent {
            session: SessionId("session".into()),
            sequence,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind,
        };
        Notice::new(
            &contract::from_adapter_event(&binding, &event, &Observation::default()).unwrap(),
            None,
            None,
        )
    }

    /// A step hint of run `run` in the session `of` belongs to.
    fn step(of: &Notice, run: &str) -> Notice {
        Notice {
            event_key: format!("{}:step:{run}", of.session_ref),
            event_name: crate::session_events::STEP_FINISHED.into(),
            body: serde_json::json!({"run_id": run}).to_string(),
            digest: String::new(),
            session_ref: of.session_ref.clone(),
            agent: None,
            scope: None,
            run_id: None,
        }
    }

    /// Each step hint goes just before the end of its own run, after that run's start; a
    /// hint whose run this write didn't end follows every turn notice. The publisher
    /// queues a write's notices in this order.
    #[tokio::test]
    async fn a_step_hint_goes_just_before_its_own_runs_end() {
        let root = tempfile::tempdir().unwrap();
        let (store, _ledger) = crate::tests::open(&root.path().join("store.db"));
        let publisher = Publisher::open(store, &crate::session_events::Unreported).unwrap();
        let ended_a = turn("turn_ended", "run_a", 1);
        let started_b = turn("turn_started", "run_b", 2);
        let ended_b = turn("turn_ended", "run_b", 3);
        let hints = vec![
            step(&ended_a, "run_c"),
            step(&ended_a, "run_b"),
            step(&ended_a, "run_a"),
        ];
        for notice in super::order(
            vec![ended_a.clone(), started_b.clone(), ended_b.clone()],
            hints.clone(),
        ) {
            publisher.enqueue(notice);
        }
        let queued: Vec<String> = publisher
            .pending_for_test(6)
            .await
            .into_iter()
            .map(|notice| notice.event_key)
            .collect();
        let expected = [
            &hints[2], &ended_a, &started_b, &hints[1], &ended_b, &hints[0],
        ]
        .map(|notice| notice.event_key.clone());
        assert_eq!(queued, expected);
    }
}
