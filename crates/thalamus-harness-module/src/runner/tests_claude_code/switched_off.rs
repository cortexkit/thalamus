//! Reading an old Claude Code chat while the person has Claude Code switched off. Its messages
//! lie in the session file, so they are read without the program.
use super::*;

/// A 2x2 PNG, as base64.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";

#[tokio::test]
async fn an_old_chat_is_read_while_claude_code_is_switched_off() {
    let mut rig = Rig::new("").await;
    let question = json!({"role": "user", "content": [
        {"type": "text", "text": "Look."},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}}
    ]});
    let answer = says("assistant", "Seen.");
    rig.append(&[
        blob(&question),
        blob(&answer),
        request("r0", None, 0, &[&question, &answer]),
    ]);
    rig.catch_up().await;
    let asked = json!({"from_ordinal": 1, "limit": 10, "media": "media_refs"});
    let page = rig.call("session.read", asked.clone()).await;
    let photo = &page["messages"][0]["message"]["content"][1]["source"]["data"];
    let media = json!({"sha256": photo["sha256"], "offset": 0, "length": 10});
    let bytes = rig.call("session.media_read", media.clone()).await;

    // As a stop of the module leaves the chat: its process is gone.
    let reference = rig.reference();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    let content = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator());
    session.content = content.unwrap();
    session.parked = true;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    rig.host.shutdown().await;
    rig.runner = Runner::with_hosts_and_clock(
        rig._f.store.clone(),
        crate::high_water::test_handle(&rig._f.store),
        rig._f.ledger.clone(),
        BTreeMap::new(),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    let off = crate::settings::parse(r#"{"claude_code":{"enabled":false}}"#).unwrap();
    rig.runner
        .set_switched_off(crate::runner_assembly::switched_off(&off));

    assert_eq!(rig.call("session.read", asked).await, page);
    assert_eq!(rig.call("session.media_read", media).await, bytes);
    let send = json!({"method": "session.send", "params": tests::send("and now?", "later")});
    let refused = rig
        .runner
        .dispatch(&rig.binding, send.to_string().as_bytes())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "harness_broken");
    assert_eq!(
        refused.message,
        "Claude Code is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses, then send your message again."
    );
}
