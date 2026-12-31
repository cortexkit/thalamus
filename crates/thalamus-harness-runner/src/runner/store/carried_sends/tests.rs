use super::*;
use crate::runner::{
    stand_in::{self, Fixture},
    store::{entry_codec, transcript::NewEntry, window::WindowInput},
};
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
    let codec = entry_codec::for_session(&session).unwrap();
    let raw: Vec<String> = stored.iter().map(|(_, body)| body.to_string()).collect();
    let inputs: Vec<_> = raw
        .iter()
        .map(|raw| WindowInput {
            entry: NewEntry {
                raw,
                written_at: 9,
                run_id: None,
                delivered_as: None,
                tag_rendered: false,
            },
            tags: &[],
        })
        .collect();
    let decoded: Vec<_> = stored
        .iter()
        .map(|(mid, body)| entry_codec::decode_with_id(codec, body, mid))
        .collect();
    let store = &f.runner.store;
    store
        .write(key, |tx| {
            tx.cut_sends_of(&session, cut)?;
            tx.ingest_decoded_window(&session, &inputs, &decoded, None)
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

/// Claude Code writes a stopped message anew with its own word about the stop. The next message
/// can join it later, or stand behind an answer that Claude Code puts between.
#[tokio::test]
async fn a_receipt_follows_a_stopped_message_that_stands_alone_and_then_joins_another() {
    let (f, key, mids) = chat(&["the person's words", "the next message"]).await;
    let stopped = user(&["the person's words\n", "[Request interrupted by user]"]);
    rewrite(&f, &key, &[&mids[0]], &[("stopped", &stopped)]);
    assert_eq!(sends_of(&f, &key, "stopped"), ["send-0"]);
    let joined = user(&[
        "the person's words\n",
        "[Request interrupted by user]\n",
        "the next message",
    ]);
    rewrite(&f, &key, &["stopped", &mids[1]], &[("joined", &joined)]);
    assert_eq!(sends_of(&f, &key, "joined"), ["send-0", "send-1"]);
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

/// A prompt that Claude Code stopped before it answered is sent once more, with the same words and
/// so under the same id. The stopped one stands before it in one message with the word about the
/// stop, and has no claim to the send.
#[tokio::test]
async fn a_prompt_sent_anew_keeps_its_send_behind_the_stopped_one() {
    let (f, key, mids) = chat(&["the person's words"]).await;
    let anew = mids[0].as_str();
    let stopped = user(&["the person's words\n", "[Request interrupted by user]"]);
    let filler = json!({"role": "assistant", "content": [
        {"type": "text", "text": "No response requested."}]});
    let prompt = user(&["the person's words"]);
    let stored = [("stopped", &stopped), ("filler", &filler), (anew, &prompt)];
    rewrite(&f, &key, &[anew], &stored);
    assert_eq!(sends_of(&f, &key, "stopped"), [""; 0]);
    assert_eq!(sends_of(&f, &key, anew), ["send-0"]);
}

/// A send whose message is gone: its words, and when it landed.
struct Strayed {
    words: String,
    landed: i64,
}

/// A stored message: its id, when it was written, and its body.
type Stored = (String, i64, Value);

/// The first message of every [`upgraded`] chat, whose send still has it.
fn seed(written: i64) -> Stored {
    ("message-0".into(), written, user(&["seed the chat"]))
}

/// Put landed receipts and a chronological history on disk as an earlier writer left them.
async fn upgraded(sends: &[Strayed], messages: &[Stored]) -> (Fixture, String, String) {
    let (f, key, _) = chat(&["seed the chat"]).await;
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
                params![key, lineage],
            )?;
            let mut delivery = tx.prepare(
                "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id)
             VALUES(?1,?2,'landed',?3,'fixture',?1)",
            )?;
            let mut send = tx.prepare(
            "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES(?1,?2,?3,?4)",
        )?;
            let mut entry = tx.prepare(
                "INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,
                        origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes,raw)
             VALUES(?1,?2,?3,?4,?5,?6,'host','fixture',?4,0,length(CAST(?7 AS BLOB)),?7)",
            )?;
            for (at, strayed) in sends.iter().enumerate() {
                let id = format!("strayed-{at}");
                delivery.execute(params![
                    id,
                    key,
                    json!({"state":{"state":"landed"},
                "host_metadata":{"message_id":format!("gone-{at}")}, "updated_at":strayed.landed,
                "request":{"text_sha256":delivery_text_sha256(&strayed.words)}})
                    .to_string()
                ])?;
                send.execute(params![
                    key,
                    id,
                    at as i64 + 2,
                    json!({"delivery_id":id}).to_string()
                ])?;
            }
            for (at, (mid, written, body)) in messages.iter().enumerate() {
                let role = body["role"].as_str();
                entry.execute(params![
                    key,
                    lineage,
                    at as i64 + 1,
                    mid,
                    written,
                    role,
                    body.to_string()
                ])?;
            }
            Ok(())
        })
        .unwrap();
    (f, key, lineage)
}

/// `groups` turns of `rows` messages each, whose last message joins the words of a send and a
/// notice after `tools` tool results.
async fn upgrade_chat(groups: usize, rows: usize, tools: usize) -> (Fixture, String, String) {
    let tool = json!({"role":"user","content":[{"type":"tool_result","content":"not a prompt"}]});
    let reply = json!({"role":"assistant","content":"an earlier reply"});
    let (mut sends, mut messages) = (Vec::new(), Vec::new());
    for group in 0..groups {
        let landed = 100_000 + 40_000 * group as i64;
        let words = format!("the person's words {group}");
        let joined = user(&[&format!("{words}\n"), "a notice"]);
        sends.push(Strayed { words, landed });
        for row in 0..rows {
            let name = format!("row-{}", messages.len() + 1);
            messages.push(if messages.is_empty() {
                seed(landed - 20_000)
            } else if row == rows - 1 {
                (format!("joined-{group}"), landed + 20_000, joined.clone())
            } else if row >= rows - 1 - tools {
                (name, landed - 100, tool.clone())
            } else {
                (name, landed - 20_000, reply.clone())
            });
        }
    }
    upgraded(&sends, &messages).await
}

fn strayed_destination(f: &Fixture, group: usize) -> String {
    f.store.with_read(|conn| conn.query_row(
        "SELECT json_extract(receipt,'$.host_metadata.message_id') FROM harness_delivery WHERE id=?1",
        [format!("strayed-{group}")], |row| row.get(0),
    )).unwrap()
}

#[tokio::test]
async fn strayed_sends_find_joined_words_after_three_or_many_tool_results() {
    for tools in [3, 24] {
        let (f, key, lineage) = upgrade_chat(1, 32, tools).await;
        assert_eq!(
            f.runner.tie_strayed_sends_of(&key, &lineage).await.unwrap(),
            1,
            "{tools} results"
        );
        assert_eq!(strayed_destination(&f, 0), "joined-0");
    }
}

/// Two sends said the same. The one that was handed over first belongs to the first message
/// that holds the words, although its receipt was changed last.
#[tokio::test]
async fn equal_words_go_to_their_messages_in_the_order_they_were_sent() {
    let strayed = |landed| Strayed {
        words: "go on".into(),
        landed,
    };
    let joined = |at: i64| {
        let body = user(&["go on\n", &format!("notice {at}")]);
        (format!("joined-{at}"), 106_000 + 4_000 * at, body)
    };
    let messages = [seed(1_000), joined(0), joined(1)];
    let (f, key, lineage) = upgraded(&[strayed(105_000), strayed(104_000)], &messages).await;
    let tied = f.runner.tie_strayed_sends_of(&key, &lineage).await;
    assert_eq!(tied.unwrap(), 2);
    assert_eq!(strayed_destination(&f, 0), "joined-0");
    assert_eq!(strayed_destination(&f, 1), "joined-1");
}

/// The words of a send can only have joined the next message. Once a later one stands without
/// them, the same words further on were said anew.
#[tokio::test]
async fn words_said_again_after_another_message_are_not_an_earlier_sends() {
    let strayed = [Strayed {
        words: "go on".into(),
        landed: 100_000,
    }];
    let again = user(&["go on\n", "a notice"]);
    let other = user(&["another question"]);
    for (between, tied) in [(None, 1), (Some(120_000), 0)] {
        let mut messages = vec![seed(1_000)];
        messages.extend(between.map(|at| ("between".to_owned(), at, other.clone())));
        messages.push(("again".into(), 130_000, again.clone()));
        let (f, key, lineage) = upgraded(&strayed, &messages).await;
        let found = f.runner.tie_strayed_sends_of(&key, &lineage).await;
        assert_eq!(found.unwrap(), tied, "{between:?}");
        let holds = if tied == 1 { "again" } else { "gone-0" };
        assert_eq!(strayed_destination(&f, 0), holds);
    }
}

#[tokio::test]
async fn strayed_sends_repair_200_receipts_in_a_20000_row_chat() {
    let (f, key, lineage) = upgrade_chat(200, 100, 24).await;
    let watch = super::super::WriteWatch::new(&key);
    assert_eq!(
        f.runner.tie_strayed_sends_of(&key, &lineage).await.unwrap(),
        200
    );
    eprintln!(
        "strayed sends, 200 receipts / 20000 rows: longest write {:?}",
        watch.longest()
    );
    for group in 0..200 {
        assert_eq!(strayed_destination(&f, group), format!("joined-{group}"));
    }
    let writes = f.runner.store.write_transactions();
    assert_eq!(
        f.runner.tie_strayed_sends_of(&key, &lineage).await.unwrap(),
        0
    );
    assert_eq!(f.runner.store.write_transactions(), writes);
}
