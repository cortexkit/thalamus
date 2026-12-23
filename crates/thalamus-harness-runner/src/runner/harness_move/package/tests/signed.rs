//! Which signature a stored part gets, and the published sample packages.

use super::super::signatures::of;
use super::*;

/// The signed parts of `row`, by id, with the payload as text.
fn signed(harness: &str, row: &Value) -> Vec<(String, String, String, String)> {
    let mut found: Vec<_> = of(harness, row)
        .into_iter()
        .filter_map(|(part, sealed)| {
            let signature = sealed.signature?;
            let data = STANDARD.decode(&signature.data).unwrap();
            let data = String::from_utf8(data).unwrap();
            Some((part, signature.provider, signature.model, data))
        })
        .collect();
    found.sort();
    found
}

fn opencode(provider: &str, model: &str, content: Value) -> Value {
    json!({"type":"assistant","model":{"providerID":provider,"id":model},"content":content})
}

fn pi(api: &str, content: Value) -> Value {
    json!({"message":{"role":"assistant","api":api,"provider":"sample","model":"model-1",
        "content":content}})
}

fn one<'a>(found: &'a [(String, String, String, String)], part: &str, model: &str) -> &'a String {
    let [(id, _, by, data)] = found else {
        panic!("one signature, not {found:?}");
    };
    assert_eq!((id.as_str(), by.as_str()), (part, model));
    data
}

#[test]
fn an_openai_item_travels_whole_on_its_first_part() {
    let part = |text: &str, id: Value, encrypted: Value| {
        json!({"type":"reasoning","text":text,
            "native":{"itemId":id,"reasoningEncryptedContent":encrypted}})
    };
    let row = |content| opencode("openai", "gpt-6", content);
    let item = |summary: &[&str], encrypted: &str| {
        let summary: Vec<_> = summary
            .iter()
            .map(|text| json!({"type":"summary_text","text":text}))
            .collect();
        json!({"type":"reasoning","id":"rs_1","summary":summary,"encrypted_content":encrypted})
    };
    let parse = |data: &String| serde_json::from_str::<Value>(data).unwrap();

    let alone = signed(
        OPENCODE2,
        &row(json!([part("Only", json!("rs_1"), json!("all"))])),
    );
    assert_eq!(parse(one(&alone, "0", "gpt-6")), item(&["Only"], "all"));
    let silent = signed(
        OPENCODE2,
        &row(json!([part("", json!("rs_1"), json!("all"))])),
    );
    assert_eq!(parse(one(&silent, "0", "gpt-6")), item(&[], "all"));

    let three = row(json!([
        {"type":"text","text":"before"},
        part("First", json!("rs_1"), json!("a third")),
        part("Second", json!("rs_1"), json!("two thirds")),
        part("Third", json!("rs_1"), json!("all")),
    ]));
    let three = signed(OPENCODE2, &three);
    assert_eq!(
        parse(one(&three, "1", "gpt-6")),
        item(&["First", "Second", "Third"], "all")
    );

    for id in [Value::Null, json!("")] {
        assert_eq!(
            signed(OPENCODE2, &row(json!([part("Text", id, json!("all"))]))),
            []
        );
    }
    let open = row(json!([part("Text", json!("rs_1"), Value::Null)]));
    assert_eq!(signed(OPENCODE2, &open), []);
}

#[test]
fn pis_signature_is_what_its_api_keeps_there() {
    let thinking = |signature: &str| json!([{"type":"thinking","thinking":"Text","thinkingSignature":signature}]);
    // Members beyond the four stay, and the text is passed on as it is.
    let item =
        r#"{ "id":"rs_1","type":"reasoning","summary":[],"encrypted_content":"all","status":null}"#;
    for api in ["openai-responses", "openai-codex-responses"] {
        let found = signed(PI, &pi(api, thinking(item)));
        assert_eq!(one(&found, "0", "model-1"), item);
        for partial in [
            "not json",
            r#"{"type":"reasoning","id":"rs_1","summary":[]}"#,
            r#"{"type":"reasoning","summary":[],"encrypted_content":"all"}"#,
            r#"{"type":"reasoning","id":"rs_1","encrypted_content":"all"}"#,
        ] {
            assert_eq!(signed(PI, &pi(api, thinking(partial))), [], "{partial}");
        }
    }
    let details = r#"[{"type":"reasoning.encrypted","data":"hidden","id":"r1"}]"#;
    let chat = |content| pi("openai-completions", content);
    let found = signed(PI, &chat(thinking(details)));
    assert_eq!(one(&found, "0", "model-1"), details);
    // Here it only names the field the text came in.
    assert_eq!(signed(PI, &chat(thinking("reasoning_content"))), []);
    assert_eq!(signed(PI, &pi("made-up-api", thinking("c2ln"))), []);

    let call = |signature: &str| {
        json!([{"type":"toolCall","id":"call_1","name":"echo","arguments":{},
            "thoughtSignature":signature}])
    };
    let found = signed(PI, &pi("google-vertex", call("c2ln")));
    assert_eq!(one(&found, "call_1", "model-1"), "c2ln");
    let detail = details.trim_matches(['[', ']']);
    let found = signed(PI, &chat(call(detail)));
    assert_eq!(one(&found, "call_1", "model-1"), details);
}

#[test]
fn opencodes_openrouter_details_travel_as_json() {
    let details = json!([{"type":"reasoning.text","text":"Text","signature":"c2ln"}]);
    let row = |details: &Value| {
        opencode(
            "openrouter",
            "vendor/model-1",
            json!([{"type":"reasoning","text":"Text","native":{"reasoningDetails":details}}]),
        )
    };
    let found = signed(OPENCODE2, &row(&details));
    let data = one(&found, "0", "vendor/model-1");
    assert_eq!(serde_json::from_str::<Value>(data).unwrap(), details);
    assert_eq!(signed(OPENCODE2, &row(&json!([]))), []);
}

#[test]
fn a_row_that_names_no_model_and_a_made_up_signature_give_none() {
    let content = json!([{"type":"thinking","thinking":"Text","signature":"c2ln"}]);
    let row = |model: Value| json!({"model":model,"message":{"content":content}});
    let found = signed(CLAUDE_CODE, &row(json!("claude-opus-5")));
    assert_eq!(one(&found, "0", "claude-opus-5"), "c2ln");
    for model in [Value::Null, json!("")] {
        assert_eq!(signed(CLAUDE_CODE, &row(model)), []);
    }
    let antigravity = json!({"role":"model","parts":[
        {"text":"Text","thought":true,"thoughtSignature":"c2ln"}]});
    assert_eq!(signed(ANTIGRAVITY, &antigravity), []);
    for own in ["cortexkit-anything", " "] {
        let content = json!([{"type":"reasoning","text":"","native":{"signature":own}}]);
        assert_eq!(signed(OPENCODE2, &opencode("anthropic", "m", content)), []);
    }
}

/// A request rerun on another model while it was answered: the row names the model that was
/// asked, and a made-up signature the one that answered.
#[test]
fn a_reply_that_passed_to_another_model_names_the_writer_of_each_part() {
    let part = |signature: &str| json!({"type":"reasoning","text":"Text","native":{"signature":signature}});
    let models = |content: Value| -> Vec<(String, String)> {
        signed(OPENCODE2, &opencode("anthropic", "claude-asked", content))
            .into_iter()
            .map(|(part, _, model, _)| (part, model))
            .collect()
    };
    let named = |part: &str, model: &str| (part.to_owned(), model.to_owned());
    let passed = part("cortexkit-server-fallback-v1:claude-asked|claude-answered");
    assert_eq!(
        models(json!([part("a"), passed, part("b")])),
        [named("0", "claude-asked"), named("2", "claude-answered")]
    );
    // Two of them, or one that names no model, leave open who wrote what.
    let unnamed = part("cortexkit-server-fallback-v1:claude-asked");
    for content in [
        json!([part("a"), passed, passed, part("b")]),
        json!([part("a"), unnamed]),
        json!([part("a"), part("cortexkit-server-fallback-usage-v1:{}")]),
    ] {
        assert_eq!(models(content), []);
    }
    let counted = part(
        r#"cortexkit-server-fallback-usage-v1:{"iterations":[{"model":"claude-asked"},{"model":"claude-answered"}]}"#,
    );
    assert_eq!(
        models(json!([part("a"), counted])),
        [named("0", "claude-answered")]
    );
}

/// The signature of a text covers the text as it was written.
#[tokio::test]
async fn a_signed_text_that_is_served_cleaned_loses_its_signature() {
    let text = |text: &str| json!({"type":"text","text":text,"native":{"thoughtSignature":"c2ln"}});
    let mut rows = prompts(0, 1);
    let mut reply = opencode(
        "google-platform",
        "gemini-3-pro",
        json!([text("As written"), text("§1§ With a tag")]),
    );
    reply["id"] = json!(mid(1));
    reply["time"] = json!({"created":1001,"completed":1002});
    rows.push(reply);
    let chat = Chat::new(OPENCODE2, rows).await;
    let folder = Folder::new();
    let facts = facts(None, 2, &mid(1));
    write(&chat.runner, &chat.reference, None, facts, &folder.path())
        .await
        .unwrap();
    let (_, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
    let signed: Vec<_> = entries[1]
        .entry
        .parts
        .iter()
        .map(|part| match part {
            Part::Text(text) => (text.text.as_str(), text.signature.is_some()),
            _ => panic!("only texts"),
        })
        .collect();
    assert_eq!(signed, [("As written", true), ("With a tag", false)]);
}

/// Compare a sample chat's package with the published one, or publish it when
/// `THALAMUS_MOVE_PACKAGE_SAMPLE_DIR` names a folder. The package's id and the session's
/// name are made up at each run, so fixed ones take their place.
pub(super) fn record(harness: &str, rows: &[Value], package: &[u8], folder: &Path) {
    let (mut header, _) = decode(package);
    header.package_id = "pkg_sample".into();
    header.source.session_ref = "sample-chat".into();
    let lines = std::str::from_utf8(package).unwrap();
    let (_, entries) = lines.split_once('\n').unwrap();
    let package = format!("{}\n{entries}", serde_json::to_string(&header).unwrap());
    let mut native = String::new();
    for row in rows {
        native.push_str(&row.to_string());
        native.push('\n');
    }
    let media = std::fs::read_to_string(folder.join("media.jsonl")).unwrap();
    if let Some(samples) = std::env::var_os("THALAMUS_MOVE_PACKAGE_SAMPLE_DIR") {
        let out = PathBuf::from(samples).join(harness);
        std::fs::create_dir_all(out.join("media")).unwrap();
        for file in std::fs::read_dir(folder.join("media")).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), out.join("media").join(file.file_name())).unwrap();
        }
        std::fs::write(out.join("package.jsonl"), &package).unwrap();
        std::fs::write(out.join("media.jsonl"), &media).unwrap();
        std::fs::write(out.join("native.jsonl"), &native).unwrap();
        return;
    }
    let published = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/thalamus-move-package-v1.1")
        .join(harness);
    for (name, content) in [
        ("package.jsonl", &package),
        ("media.jsonl", &media),
        ("native.jsonl", &native),
    ] {
        let stored = std::fs::read_to_string(published.join(name)).unwrap_or_default();
        assert_eq!(&stored, content, "{harness}/{name}");
    }
}
