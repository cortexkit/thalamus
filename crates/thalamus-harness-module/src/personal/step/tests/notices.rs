use super::*;
use cortexkit_role_compaction::read::NoticeOrigin;

fn accepted(chat: &Chat, id: &str) {
    chat.opened.apps.db().with_conn_fenced(|tx| tx.execute(
        "INSERT INTO personal_notice(chat,caller,send_id,digest,text,label,source,modes,message_id,handing_to)
         VALUES(?1,'aft','command',x'00','Command finished.','Notice from Code Tools','aft','[]',?2,'window')",
        params![SESSION, id],
    )).unwrap();
}

fn age_delivered(chat: &Chat, entry: &str) {
    let db = chat.opened.apps.db();
    assert_eq!(db.with_conn_fenced(|tx| tx.execute(
        "UPDATE personal_notice SET state='delivered',stored_id=?1,ended_at_ms=0,text=NULL,handing_to=NULL WHERE chat=?2",
        params![entry, SESSION],
    )).unwrap(), 1);
    crate::personal::notices::db::maintain_for_test(db);
}

async fn entries(chat: &Chat, id: &str) -> Value {
    let mut mc = crate::runner::stand_in::binding_as("magic-context");
    mc.identity = subc_protocol::BindIdentity::new(chat.harness, SESSION);
    let answer = chat
        .opened
        .runner
        .compaction_serve(
            &mc,
            "session.entries",
            json!({"select":{"by":"after"},"detail":"full"}),
        )
        .await
        .unwrap();
    answer["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == id)
        .unwrap_or_else(|| panic!("{id} missing from {answer}"))
        .clone()
}

#[tokio::test]
async fn personal_notice_opencode_entries_keep_the_origin_before_and_after_the_receipt_ages() {
    let f = Fixture::new().await;
    f.managed();
    accepted(&f, "msg_notice");
    f.user("person", "Test");
    f.row(
        "msg_notice",
        "synthetic",
        json!({"text":"Command finished.","time":{"created":2}}),
    );
    f.step("msg_notice", json!({})).await.unwrap();
    let pending = entries(&f, "msg_notice").await;
    assert_eq!(pending["notice"], json!(NoticeOrigin::new("aft")));
    age_delivered(&f, "msg_notice");
    assert_eq!(entries(&f, "msg_notice").await, pending);
    assert!(entries(&f, "person").await["notice"].is_null());
}

#[tokio::test]
async fn personal_notice_pi_entries_keep_the_origin_from_the_assigned_id_as_it_ages() {
    let f = PiFixture::new().await;
    f.managed();
    accepted(&f, "msg_notice");
    f.header();
    f.user("person", None, "Test");
    f.entry("pi-entry", Some("person"), json!({"type":"custom_message","customType":"cortexkit-notice",
        "content":"Command finished.","display":true,"details":{"cortexkit":{"id":"msg_notice","source":"aft"}}}));
    f.step("pi-entry", json!({})).await.unwrap();
    let fresh = entries(&f, "pi-entry").await;
    assert_eq!(fresh["notice"], json!(NoticeOrigin::new("aft")));
    age_delivered(&f, "pi-entry");
    assert_eq!(entries(&f, "pi-entry").await, fresh);
    assert!(entries(&f, "person").await["notice"].is_null());
}
