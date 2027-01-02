/// A model request after a summary waits for the messages kept from before it. They come from
/// OpenCode's database as OpenCode would answer them, whatever its server is doing.
#[tokio::test]
async fn the_rows_below_a_marker_are_read_without_the_server() {
    let f = request_fixture(json!({})).await;
    let endpoint = endpoint_for(&f);
    let chat = crate::opencode2::stored_media::TestChat::new(&endpoint.host.server_key(), "ses_a");
    let reply = |input: &str| {
        format!(
            concat!(
                r#"{{"time":{{"created":4,"completed":5}},"agent":"build","#,
                r#""model":{{"id":"claude-opus-5","providerID":"anthropic"}},"#,
                r#""content":[{{"type":"tool","id":"call_1","name":"read","#,
                r#""state":{{"status":"completed","input":{},"content":[]}},"#,
                r#""time":{{"created":4}}}}],"finish":"tool-calls"}}"#
            ),
            input
        )
    };
    chat.write("msg_call", "assistant", 1, &reply(r#"{"path":"a","limit":3}"#));
    chat.write("msg_asked", "user", 2, r#"{"time":{"created":6},"text":"go on"}"#);
    chat.write("msg_redone", "user", 3, r#"{"time":{"created":7},"text":"as it is now"}"#);
    let server = endpoint.host.server_key();
    let mids = ["msg_call", "msg_asked", "msg_redone"];
    let stored = super::super::content::texts_on_disk(&server, "ses_a", &mids);
    let row = |mid: &str| Row::new(serde_json::from_str(&stored[mid]).unwrap());

    let rows = [row("msg_call"), row("msg_asked")];
    let texts = endpoint.row_texts("ses_a", "msg_marker", &rows).await.unwrap();
    assert!(texts[0].contains(r#""input":{"path":"a","limit":3}"#), "{texts:?}");
    assert_eq!(texts, [stored["msg_call"].clone(), stored["msg_asked"].clone()]);

    // The runner knows another text of this one, so only the server can say which is right.
    let mut known = (*row("msg_redone")).clone();
    known["text"] = json!("as it was");
    let answer = endpoint.row_texts("ses_a", "msg_marker", &[Row::new(known)]).await;
    assert_eq!(answer, Err("shim_unavailable"));
}
