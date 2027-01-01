//! What a page of messages costs: the store and the harness are asked about the page, not about
//! each message.
use super::*;
use crate::runner::tests_sweep_cost::count_work_async;

#[tokio::test]
async fn a_page_asks_the_store_for_all_its_sizes_at_once() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    for turn in 0..3 {
        let mut request = send("hello", &format!("turn-{turn}"));
        if turn == 0 {
            request["plan"] = worker_plan();
        }
        f.call(&owner(), "session.send", request).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "hi");
        f.observe(&reference).await;
    }
    for media in ["inline", "media_refs"] {
        let params = json!({"limit": 10, "media": media});
        let (page, alone) = count_work_async(
            "one message's size",
            f.call(&owner(), "session.read", params),
        )
        .await;
        let page = page.unwrap();
        assert_eq!(page["messages"].as_array().unwrap().len(), 6, "{page}");
        assert_eq!(alone, 0, "{media}");
    }
}

/// A message with pictures is stored far larger than it is served. The first batch goes by the
/// stored sizes and holds few of them; the rest came one by one, 300 requests for one page of a
/// chat full of screenshots.
#[tokio::test]
async fn a_page_of_pictures_reads_its_bodies_in_few_batches() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    let picture = format!("data:image/png;base64,{}", "AAAA".repeat(8 * 1024));
    for turn in 0..12 {
        let mut request = send("look", &format!("turn-{turn}"));
        if turn == 0 {
            request["plan"] = worker_plan();
        }
        f.call(&owner(), "session.send", request).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let call = json!({"type": "tool", "id": format!("call_{turn}"), "name": "read",
        "state": {"status": "completed", "input": {"filePath": "/x"}, "content": [
            {"type": "text", "text": "ok"},
            {"type": "file", "mime": "image/png", "uri": picture},
        ]}});
        let said = json!({"type": "text", "text": "seen"});
        f.host.reply(&f.host.only(), json!([call, said]));
        f.observe(&reference).await;
    }
    let params = json!({"limit": 50, "media": "media_refs", "max_bytes": 65_536});
    let caller = owner();
    let read = || f.call(&caller, "session.read", params.clone());
    let (page, alone) = count_work_async("one message's body", read()).await;
    assert_eq!(page.unwrap()["messages"].as_array().unwrap().len(), 24);
    assert_eq!(alone, 0);
    let (page, batches) = count_work_async("a batch of bodies", read()).await;
    page.unwrap();
    assert!(batches <= 3, "{batches} batches");
}

/// Sharing a connection doesn't freeze what is read: each read is a snapshot of its own.
#[tokio::test]
async fn reads_that_share_a_connection_see_what_is_written_between_them() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", {
        let mut request = send("hello", "first");
        request["plan"] = worker_plan();
        request
    })
    .await
    .unwrap();
    let store = &f.runner.store;
    let noted = || {
        let read = store.snapshot(&reference, |tx| Ok(tx.transport()?.1["noted"].clone()));
        read.unwrap()
    };
    store
        .with_one_connection(|| {
            assert_eq!(noted(), Value::Null);
            let write = store.write(&reference, |tx| {
                let mut state = tx.transport()?.1;
                state["noted"] = json!("now");
                tx.put_transport(&state)
            });
            write.unwrap();
            assert_eq!(noted(), "now");
            // A read inside another one has a connection of its own.
            let inner = store.snapshot(&reference, |_| Ok(noted()));
            assert_eq!(inner.unwrap(), "now");
        })
        .unwrap();
}
