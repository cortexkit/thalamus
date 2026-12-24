//! What a page of messages costs: the store is asked about the page, not about each message.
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
