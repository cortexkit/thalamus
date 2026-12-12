//! Positive proof of an unwritten line permits one fresh keyed handover.
use super::{Replay, ReplayKey};
use thalamus_holder::protocol::{OpRecord, OpState};

pub(super) enum Next {
    Write,
    Handed,
    Unknown,
}

#[async_trait::async_trait]
pub(super) trait ReplayLink: Sync {
    async fn lookup(&self, key: &str) -> Result<Option<OpRecord>, ()>;
    fn persist(&self, replay: &Replay) -> Result<(), ()>;
}

pub(super) async fn next(
    replay: &mut Replay,
    member: &str,
    link: &impl ReplayLink,
) -> Result<Next, ()> {
    loop {
        let Some(op) = link.lookup(&replay.key(member)).await? else {
            return Ok(Next::Write);
        };
        if op.state != OpState::Done {
            return Ok(Next::Unknown);
        }
        let result = op.result.as_ref();
        if result.is_some_and(|result| result["written"] == true) {
            return Ok(Next::Handed);
        }
        if !result.is_some_and(|result| result["error"] == "not_sent")
            || replay.retries.contains(member)
        {
            return Ok(Next::Unknown);
        }
        let mut retried = replay.clone();
        retried.retries.insert(member.into());
        // Persist the updated replay before looking up or writing the retry, so a
        // replacement module always names the same second and final handover.
        link.persist(&retried)?;
        *replay = retried;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, sync::Mutex};

    struct StandIn {
        intent: Mutex<String>,
        ops: Mutex<BTreeMap<String, OpRecord>>,
        journal: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl ReplayLink for StandIn {
        async fn lookup(&self, key: &str) -> Result<Option<OpRecord>, ()> {
            Ok(self.ops.lock().unwrap().get(key).cloned())
        }
        fn persist(&self, replay: &Replay) -> Result<(), ()> {
            *self.intent.lock().unwrap() = serde_json::to_string(replay).unwrap();
            Ok(())
        }
    }

    impl StandIn {
        fn load(&self) -> Replay {
            serde_json::from_str(&self.intent.lock().unwrap()).unwrap()
        }
        fn answer(&self, replay: &Replay, state: OpState, result: serde_json::Value) {
            let key = replay.key("message");
            self.ops.lock().unwrap().insert(
                key.clone(),
                OpRecord {
                    op_id: key,
                    fingerprint: "same exact prompt".into(),
                    conflict: Some("stdin".into()),
                    state,
                    result: Some(result),
                    once: false,
                    subject: None,
                },
            );
        }
        fn deliver(&self, replay: &Replay) {
            let saved = self.load();
            assert!(
                saved.retries.contains("message"),
                "retry was not durable before writing"
            );
            self.journal
                .lock()
                .unwrap()
                .push("the original message".into());
            self.answer(replay, OpState::Done, serde_json::json!({"written":true}));
        }
    }

    fn fixture() -> (StandIn, Replay) {
        let replay = Replay {
            run: "successor".into(),
            members: vec!["message".into()],
            cleared: true,
            retries: Default::default(),
        };
        let host = StandIn {
            intent: Mutex::new(serde_json::to_string(&replay).unwrap()),
            ops: Mutex::default(),
            journal: Mutex::default(),
        };
        host.answer(
            &replay,
            OpState::Done,
            serde_json::json!({"error":"not_sent"}),
        );
        (host, replay)
    }

    #[tokio::test]
    async fn a_proven_unwritten_replay_is_retried_once_and_delivered() {
        let (host, mut replay) = fixture();
        let first_key = replay.key("message");
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Write)
        ));
        assert_eq!(replay.key("message"), format!("{first_key}-retry"));
        host.deliver(&replay);
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Handed)
        ));
        assert_eq!(
            host.journal.lock().unwrap().as_slice(),
            ["the original message"]
        );
    }

    #[tokio::test]
    async fn two_proven_unwritten_replays_end_unknown_without_a_third_key() {
        let (host, mut replay) = fixture();
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Write)
        ));
        let retry_key = replay.key("message");
        host.answer(
            &replay,
            OpState::Done,
            serde_json::json!({"error":"not_sent"}),
        );
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Unknown)
        ));
        assert_eq!(replay.key("message"), retry_key);
        assert!(host.journal.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_restarted_replay_uses_its_stored_retry_key_and_never_writes_it_twice() {
        let (host, mut replay) = fixture();
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Write)
        ));
        let mut restarted = host.load();
        assert!(matches!(
            next(&mut restarted, "message", &host).await,
            Ok(Next::Write)
        ));
        host.deliver(&restarted);
        let mut restarted_again = host.load();
        assert!(matches!(
            next(&mut restarted_again, "message", &host).await,
            Ok(Next::Handed)
        ));
        assert_eq!(host.journal.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_unknown_retry_never_authorizes_another_write() {
        let (host, mut replay) = fixture();
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Write)
        ));
        host.answer(&replay, OpState::Unknown, serde_json::Value::Null);
        assert!(matches!(
            next(&mut replay, "message", &host).await,
            Ok(Next::Unknown)
        ));
        assert!(host.journal.lock().unwrap().is_empty());
    }
}
