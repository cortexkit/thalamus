//! What a message of several sends says of them, before and after it is sealed.
use super::samples::{closed, seal};
use super::*;

/// Two sends wrote the notice of each chat, the second in another agent's words. The entry
/// names what the read facts name, the first send's agent or nobody. Whether a provider may
/// drop the notice is the entry's word, here the second send's. The sealed form keeps one answer
/// for both, and refuses a message where they differ.
#[tokio::test]
async fn a_message_of_two_sends_names_the_first_ones_agent_and_is_sealed() {
    for harness in [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY] {
        let chat = full_chat(harness).await;
        let sessions = &chat.runner.compaction().unwrap().sessions;
        let store = sessions.store_for_test();
        let mut stored = store.load(&chat.reference).unwrap();
        stored.setup.entry_speaks_for = true;
        store.put(&chat.reference, &stored).unwrap();
        let count = chat.entries().await.len();
        let session = chat.runner.session(&chat.reference).unwrap().unwrap();
        let mid = if harness == ANTIGRAVITY {
            "step-8"
        } else {
            "fixture-notice"
        };
        let receipt = json!({"state":{"state":"landed"},"host_metadata":{"message_id":mid}});
        chat._fixture
            .store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id)
                     VALUES ('second-delivery',?1,'landed',?2,'sample','second-send')",
                    rusqlite::params![chat.reference, receipt.to_string()],
                )
                .map(drop)
            })
            .unwrap();
        let second = json!({
            "send_id":"second-send", "lineage":session.lineage, "fields":{},
            "delivery":"prompt", "run_id":"fixture-run", "delivery_id":"second-delivery",
            "state":"accepted", "first":false, "accepted_at":1201,
            "ordered":{"modes":[],"sender":"fixture-module"},
            "marks":{"notice":true,"speaks_for":{"agent_id":"another-speaker"}}
        });
        chat.runner
            .store
            .write(&chat.reference, |tx| tx.put_send("second-send", &second))
            .unwrap();

        // The notice of the Antigravity chat has no agent.
        let first = (harness != ANTIGRAVITY)
            .then(|| json!({"agent_id":"fixture-speaker","name":"Example"}));
        let entries = chat.entries().await;
        let entry = entries.iter().find(|entry| entry.mid == mid).unwrap();
        assert_eq!(json!(entry.speaks_for), json!(first), "{harness}");
        let messages = closed(&chat, count).await;
        let message = messages.iter().find(|m| m.entry.mid == mid).unwrap();
        assert_eq!(json!(message.entry.speaks_for), json!(first), "{harness}");
        assert_eq!(message.facts.get("speaks_for"), first.as_ref(), "{harness}");
        let notice = message.entry.notice.as_ref().unwrap();
        // A message is kept when one of its notices is, here the first one. The Antigravity
        // chat's first notice isn't.
        let kept = harness != ANTIGRAVITY;
        assert_eq!(notice.keep, kept, "{harness}");
        let fact = kept.then_some(json!(true));
        assert_eq!(message.facts.get("keep"), fact.as_ref(), "{harness}");
        seal(tempfile::tempdir().unwrap().path(), harness, &messages).await;
    }
}
