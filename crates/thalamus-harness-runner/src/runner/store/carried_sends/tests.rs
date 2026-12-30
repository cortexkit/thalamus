use super::*;
use crate::runner::stand_in::{self, Fixture};
use serde_json::json;

/// A Claude Code chat whose sends `texts` each have a message of their own; the messages' ids.
async fn chat(texts: &[&str]) -> (Fixture, String, Vec<String>) {
    let f = stand_in::fixture_for(host::CLAUDE_CODE);
    let mut owner = stand_in::owner();
    owner.identity.harness = host::CLAUDE_CODE.into();
    let key = owner.session_ref().unwrap();
    let mut mids = Vec::new();
    for (at, text) in texts.iter().enumerate() {
        let send_id = format!("send-{at}");
        let mut params = json!({"prompt": text, "send_id": send_id});
        if at == 0 {
            params["model"] = json!({"provider": "anthropic", "model": "claude-haiku-5-5"});
        } else {
            params["delivery"] = json!("steer");
        }
        f.call(&owner, "session.send", params).await.unwrap();
        f.handover_finished(&key).await;
        mids.push(land(&f, &key, at));
    }
    (f, key, mids)
}

/// Give the newest send the receipt of a message that Claude Code has written; its id. The
/// stand-in host stores messages as OpenCode does, which nobody reads in a Claude Code chat.
fn land(f: &Fixture, key: &str, at: usize) -> String {
    const NEWEST: &str = "id=(SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send
         ORDER BY seq DESC LIMIT 1)";
    let mid = format!("message-{at}");
    let landed = json!({"state": "landed", "via": "native",
        "evidence": {"evidence": "host_history", "message_id": mid}});
    let metadata = json!({"encoding": "stand-in", "message_id": mid, "part_id": ""});
    let written = f.runner.store.write(key, |tx| {
        let state: String = tx.tx.query_row(
            &format!("SELECT state FROM harness_delivery WHERE {NEWEST}"),
            [],
            |row| row.get(0),
        )?;
        if state != "landed" {
            tx.tx.execute(
                &format!(
                    "UPDATE harness_delivery SET state='landed',
                         receipt=json_set(receipt,'$.state',json(?1)) WHERE {NEWEST}"
                ),
                [landed.to_string()],
            )?;
        }
        tx.tx.execute(
            &format!(
                "UPDATE harness_delivery
                 SET receipt=json_set(receipt,'$.host_metadata',json(?1)) WHERE {NEWEST}"
            ),
            [metadata.to_string()],
        )
    });
    assert_eq!(written.unwrap(), 1, "{mid}");
    mid
}

/// Remove `cut` and store `stored` in one write, as a rewrite of the history's end does.
fn rewrite(f: &Fixture, key: &str, cut: &[&str], stored: &[(&str, &Value)]) {
    let session = f.runner.session(key).unwrap().unwrap();
    let store = &f.runner.store;
    store
        .write(key, |tx| {
            tx.cut_sends_of(&session, cut)?;
            tx.carry_sends(stored)
        })
        .unwrap();
}

/// The keys of the sends that wrote message `mid`, in the order they were handed over.
fn sends_of(f: &Fixture, key: &str, mid: &str) -> Vec<String> {
    let sends = f
        .runner
        .store
        .read(key, |tx| tx.message_send_deliveries(mid));
    let sends = sends.unwrap().into_iter();
    sends.map(|send| send.send_id.unwrap()).collect()
}

fn user(texts: &[&str]) -> Value {
    let block = |text: &&str| json!({"type": "text", "text": text});
    json!({"role": "user", "content": texts.iter().map(block).collect::<Vec<_>>()})
}

#[tokio::test]
async fn a_receipt_follows_the_words_into_the_message_that_joins_them() {
    let (f, key, mids) = chat(&["the person's words", "a notice"]).await;
    let cut: Vec<&str> = mids.iter().map(String::as_str).collect();
    let answer = json!({"role": "assistant", "content": [
        {"type": "text", "text": "a notice"}, {"type": "text", "text": "more"}]});
    let joined = user(&["the person's words\n", "a notice\n", "the next message"]);
    rewrite(&f, &key, &cut, &[("answer", &answer), ("joined", &joined)]);
    assert_eq!(sends_of(&f, &key, "joined"), ["send-0", "send-1"]);
    for gone in cut {
        assert_eq!(sends_of(&f, &key, gone), [""; 0]);
    }
}

#[tokio::test]
async fn a_receipt_stays_when_its_message_does_or_its_words_are_gone() {
    let (f, key, mids) = chat(&["kept", "yes"]).await;
    let (kept, gone) = (mids[0].as_str(), mids[1].as_str());
    // The first message is stored again; the second one's words are only typed anew.
    let (again, typed) = (user(&["kept"]), user(&["yes"]));
    let quoting = user(&["kept\n", "yes, and more"]);
    let stored = [(kept, &again), ("typed", &typed), ("quoting", &quoting)];
    rewrite(&f, &key, &[kept, gone], &stored);
    assert_eq!(sends_of(&f, &key, kept), ["send-0"]);
    assert_eq!(sends_of(&f, &key, gone), ["send-1"]);
    // Another write knows nothing of it.
    let joined = user(&["yes\n", "more"]);
    rewrite(&f, &key, &[], &[("later", &joined)]);
    assert_eq!(sends_of(&f, &key, gone), ["send-1"]);
}
