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

/// zz: how long a page of a working chat takes.
#[tokio::test]
async fn zz_time_of_a_page_with_tool_calls() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    for turn in 0..40 {
        let mut request = send("do it", &format!("turn-{turn}"));
        if turn == 0 {
            request["plan"] = worker_plan();
        }
        f.call(&owner(), "session.send", request).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let call = |n: usize| {
            json!({"type": "tool", "id": format!("call_{turn}_{n}"), "name": "read",
            "time": {"created": 1, "completed": 2},
            "state": {"status": "completed", "input": {"filePath": "/x"}, "content": [
                {"type": "text", "text": "line of a file\n".repeat(300)},
            ]}})
        };
        let said =
            json!({"type": "text", "text": "seen and understood, going on with the next one"});
        f.host
            .reply(&f.host.only(), json!([call(0), call(1), said]));
        f.observe(&reference).await;
    }
    let caller = owner();
    let params = json!({"limit": 400, "media": "media_refs", "tool_media": "refs", "max_bytes": 2_000_000, "include_display_facts": true, "from_ordinal": 1});
    for round in 0..6 {
        let started = std::time::Instant::now();
        let page = f
            .call(&caller, "session.read", params.clone())
            .await
            .unwrap();
        println!(
            "ZZ round {round}: {} messages, {} bytes, {:?}",
            page["messages"].as_array().unwrap().len(),
            page.to_string().len(),
            started.elapsed()
        );
    }
}
