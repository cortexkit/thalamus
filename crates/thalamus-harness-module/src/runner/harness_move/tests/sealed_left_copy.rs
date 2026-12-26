//! The copy that a chat with sealed messages leaves on a computer, while it lives on the other.
use super::*;

const ELSEWHERE: &str = cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE;

/// The owner's reads and sends, and the reads of the chat's compaction provider.
async fn assert_answers_nothing(computer: &Computer) {
    let owner = owner_of(&computer.rig);
    let page = json!({"from_ordinal": 1, "limit": 5, "include_sealed": true});
    let entries = json!({"select": {"by": "tags", "tags": [1]}, "detail": "full"});
    for (binding, method, params) in [
        (&owner, "session.read", page),
        (&owner, "session.head", json!({})),
        (
            &owner,
            "session.send",
            json!({"prompt": "Go on", "send_id": "new"}),
        ),
        (&computer.rig.provider, "session.entries", entries),
    ] {
        let answer = dispatch(&computer.reads(), binding, method, params).await;
        assert_eq!(answer.unwrap_err().code, ELSEWHERE, "{method}");
    }
}

/// The owner's release of the chat on `computer`.
async fn delete(computer: &Computer) -> Result<Value, Refusal> {
    let owner = owner_of(&computer.rig);
    dispatch(&computer.reads(), &owner, "session.release", json!({})).await
}

/// The backup streams that `computer` still has to discard, or to ask about.
fn owed(computer: &Computer) -> Vec<(String, String, bool)> {
    let read = computer.world.store.with_read(|conn| {
        conn.prepare(
            "SELECT session_ref,agent_id,confirmed FROM harness_runner_stream_discard
             ORDER BY session_ref",
        )?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect()
    });
    read.unwrap()
}

#[tokio::test]
async fn a_chat_that_comes_back_to_its_copy_reads_again_at_once() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    assert_answers_nothing(&here).await;
    here.restart();
    assert_answers_nothing(&here).await;

    // While the chat is on its way back, the copy is needed.
    let mut sample = Vec::new();
    let refs = send(&mut there, &cut(2), &parts, &mut sample).await;
    let params = json!({"refs": refs, "cutId": cut(2)});
    here.call("import", params).await.unwrap();
    assert_eq!(delete(&here).await.unwrap_err().code, "session_moving");
    assert_answers_nothing(&here).await;
    arrive(&mut there, &mut here, &cut(2), &refs, &mut sample).await;
    assert_eq!(here.old_messages(border).await, before);
    assert_answers_nothing(&there).await;
}

/// The chat's sealed files go with the copy, unless an earlier session of the chat on this
/// computer names them. The chat can come back after that, and be deleted here again.
#[tokio::test]
async fn a_deleted_copy_takes_its_sealed_files_along_and_the_chat_comes_back_whole() {
    let (mut here, mut there, border, parts) = two().await;
    let before = here.old_messages(border).await;
    go(&mut here, &mut there, &cut(1), &parts).await;
    go(&mut there, &mut here, &cut(2), &parts).await;
    let (sealed, still_owed) = (files(&there.archive()), owed(&there));
    assert!(!sealed.is_empty());

    assert_eq!(delete(&there).await.unwrap(), json!({"state": "deleted"}));
    assert!(files(&there.archive()).is_empty());
    for restarted in [false, true] {
        if restarted {
            there.restart();
        }
        assert_eq!(delete(&there).await.unwrap(), json!({"state": "absent"}));
        assert_answers_nothing(&there).await;
    }
    assert_eq!(owed(&there), still_owed);
    assert_eq!(there.door.calls("session.discard"), 0);
    assert_eq!(here.old_messages(border).await, before);

    // This rig's harness says that it deletes its files, and leaves them.
    std::fs::remove_dir_all(there.journal().parent().unwrap()).unwrap();
    go(&mut here, &mut there, &cut(3), &parts).await;
    assert_eq!(there.old_messages(border).await, before);

    // The chat was on another harness here before, and that session names the part, too.
    let sealed = files(&here.archive());
    assert_eq!(delete(&here).await.unwrap(), json!({"state": "deleted"}));
    assert_eq!(files(&here.archive()), sealed);
    std::fs::remove_dir_all(here.journal().parent().unwrap()).unwrap();
    go(&mut there, &mut here, &cut(4), &parts).await;
    assert_eq!(here.old_messages(border).await, before);
    assert_eq!(delete(&there).await.unwrap(), json!({"state": "deleted"}));
    assert!(files(&there.archive()).is_empty());
}
