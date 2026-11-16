//! A send reads its host with the session's lock released. What the host hands over
//! meanwhile must not refuse the send when the read doesn't depend on it.
use super::*;
use std::time::Duration;
use tokio::sync::oneshot;

/// A send between runs asks its host which model the session uses (`head_selection`),
/// with the session's lock released. The host is often still handing over the last run's
/// messages then. A message stored during that read is no reason to refuse the send:
/// which model the host uses doesn't depend on the session's messages.
#[tokio::test]
async fn a_message_stored_while_a_send_reads_its_hosts_model_doesnt_refuse_the_send() {
    let f = fixture();
    f.call(&owner(), "session.send", send("first", "s1"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answered");
    f.observe(&reference).await;

    let (started, entered) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *f.host.pause_next_model.lock().unwrap() = Some((started, resumed));
    let runner = f.runner.clone();
    let wire = json!({"method": "session.send", "params": send("second", "s2")}).to_string();
    let sending = tokio::spawn(async move { runner.dispatch(&owner(), wire.as_bytes()).await });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("the send didn't ask its host for the session's model")
        .unwrap();

    // While the send waits, the host hands over one more message of the turn that ended.
    f.host.push(json!({"id": "m0900", "type": "assistant",
        "time": {"created": 900, "completed": 900}, "finish": "stop",
        "content": [{"type": "text", "text": "a late message"}]}));
    f.runner.catch_up(&reference).await;
    resume.send(()).unwrap();

    let sent = sending
        .await
        .unwrap()
        .unwrap_or_else(|refusal| panic!("the send was refused: {refusal:?}"));
    let sent: Value = serde_json::from_str(&sent).unwrap();
    assert!(sent["run_id"].is_string(), "{sent}");
}
