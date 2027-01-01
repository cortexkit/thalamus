//! Two messages of different senders that Claude Code writes as one, because the first got no
//! answer. Each keeps its own sender, whichever came first: a notice must not become the
//! person's words, nor the person's words a notice.
use super::live::played;
use super::untaken_steers::stopped;
use super::*;
use serde_json::json;

const TYPED: &str = "the person's words";
const NOTICE: &str = "<system-reminder>a module's words</system-reminder>";
const STOPPED: &str = "[Request interrupted by user]\n";

fn typed() -> Value {
    json!({"prompt": TYPED, "send_id": "typed", "client_message_id": "app-typed"})
}

fn notice() -> Value {
    json!({"prompt": NOTICE, "send_id": "notice", "notice": true})
}

/// A chat in which `first` got no answer, its turn was stopped, and `second` came.
async fn joined(name: &str, first: Value, second: Value) -> Rig {
    let rig = played(name).await;
    let text = |send: &Value| send["prompt"].as_str().unwrap().to_owned();
    let (first_text, second_text) = (text(&first), text(&second));
    let first_id = first["send_id"].as_str().unwrap().to_owned();
    let second_id = second["send_id"].as_str().unwrap().to_owned();
    let uuid = rig.handed(first).await;
    rig.took(&uuid, &says("user", &first_text), "first-request");
    let run = rig.settled_send(&first_id).await["run_id"].clone();
    stopped(&rig);
    rig.ended_run(&run).await;

    let uuid = rig.handed(second).await;
    rig.stdout(json!({"type": "system", "subtype": "init"}));
    rig.stdout(json!({"type": "command_lifecycle", "state": "started", "command_uuid": uuid}));
    let block = |text: &str| json!({"type": "text", "text": text});
    let whole = json!({"role": "user", "content": [
        block(&format!("{first_text}\n")), block(STOPPED), block(&second_text)]});
    let own = says("user", &second_text);
    rig.append(&[
        json!({"type": "user", "uuid": uuid, "message": own}).to_string(),
        blob(&whole),
        request("second-request", None, 0, &[&whole]),
    ]);
    rig.settled_send(&second_id).await;
    assert_eq!(
        only_message(&rig).await["message"]["content"],
        whole["content"]
    );
    rig
}

async fn only_message(rig: &Rig) -> Value {
    let page = rig
        .call("session.read", json!({"include_display_facts": true}))
        .await;
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "{page}");
    messages[0].clone()
}

/// Each named send of a message: its key, its words, and whether it is a notice.
fn named(message: &Value) -> Vec<(String, String, bool)> {
    let sends = message["joined_sends"].as_array();
    let sends = sends.unwrap_or_else(|| panic!("no list: {message}"));
    let item = |send: &Value| {
        let part = send["part"].as_u64().unwrap() as usize;
        let text = message["message"]["content"][part]["text"].as_str();
        let at = |end: &str| send[end].as_u64().unwrap() as usize;
        (
            send["send_id"].as_str().unwrap().to_owned(),
            text.unwrap()[at("start")..at("end")].to_owned(),
            send["notice"] == true,
        )
    };
    sends.iter().map(item).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_message_of_the_person_stays_the_persons_beside_a_notice() {
    let rig = joined("cc-joined-typed-first", typed(), notice()).await;
    let message = only_message(&rig).await;
    assert_eq!(message["send_id"], "typed", "{message}");
    assert_ne!(message["notice"], true, "{message}");
    assert_eq!(
        named(&message),
        [
            ("typed".into(), TYPED.into(), false),
            ("notice".into(), NOTICE.into(), true),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_notice_stays_a_notice_beside_the_persons_message() {
    let rig = joined("cc-joined-notice-first", notice(), typed()).await;
    let message = only_message(&rig).await;
    assert_eq!(message["send_id"], "notice", "{message}");
    assert_eq!(
        named(&message),
        [
            ("notice".into(), NOTICE.into(), true),
            ("typed".into(), TYPED.into(), false),
        ]
    );
    // The notice alone gives the message its sender, so the outline says that it is a notice and
    // that two messages were joined in it.
    let outline = rig.call("session.outline", json!({})).await;
    let listed = &outline["entries"][0];
    assert_eq!(
        (&listed["notice"], &listed["joined"]),
        (&json!(true), &json!(2)),
        "{outline}"
    );
}

/// Versions up to 0.1.5 left the first send at the message that was gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chat_from_an_earlier_version_gets_its_senders_back() {
    let rig = joined("cc-joined-earlier-version", typed(), notice()).await;
    // While a turn runs, the runner reads the newest message again and ties its sends itself.
    let run = rig.settled_send("notice").await["run_id"].clone();
    stopped(&rig);
    rig.ended_run(&run).await;
    let right = only_message(&rig).await;
    let db = rig.runner.move_store_for_test();
    let version = || async {
        let head = rig.call("session.head", json!({})).await;
        head["history_version"].as_u64().unwrap()
    };
    let before = version().await;
    // The played session dates its messages, and a send is looked for near its landing.
    let left = db.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE harness_delivery
             SET receipt=json_set(receipt,'$.host_metadata.message_id','gone','$.updated_at',?1)
             WHERE id=(SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send
                 WHERE json_extract(send_id,'$[1]')='typed')",
            [right["written_at"].as_i64()],
        )
    });
    assert_eq!(left.unwrap(), 1);
    let wrong = only_message(&rig).await;
    assert_eq!(wrong["send_id"], "notice", "{wrong}");
    assert!(wrong["joined_sends"].is_null(), "{wrong}");
    rig.runner.tie_strayed_sends_for_test().await;
    assert_eq!(only_message(&rig).await, right);
    let tied = version().await;
    assert!(tied > before, "apps read the message again");
    rig.runner.tie_strayed_sends_for_test().await;
    assert_eq!(version().await, tied, "nothing is left to do");
}
