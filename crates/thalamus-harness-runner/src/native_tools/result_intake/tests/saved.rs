//! What a cut result looks like when its note names the file with the whole text: the same as
//! without a file but for the note, in every form a provider answers in, and within a host's
//! own limit.
use super::*;
use crate::native_tools::saved_outputs::{Keeper, Saving};
use subc_protocol::BindIdentity;

struct Place {
    data: tempfile::TempDir,
}

impl Place {
    fn new() -> Self {
        Self {
            data: tempfile::tempdir().unwrap(),
        }
    }

    fn saving(&self, policy: Policy) -> Policy {
        let keeper = Keeper::below(self.data.path().canonicalize().unwrap()).unwrap();
        let bind = BindIdentity::new("harness", "session");
        Policy {
            saving: Some(Saving::new(keeper, &bind, "call")),
            ..policy
        }
    }

    /// The text of the call's file, which is taken away for the next call.
    fn take(&self) -> Option<String> {
        use cortexkit_role_llm_runner::saved_output::{file_name, folder};
        let data = self.data.path();
        let folder = folder(data, crate::MODULE_ID, "harness", "session").unwrap();
        let path = folder.join(file_name("call"));
        let text = std::fs::read_to_string(&path).ok()?;
        std::fs::remove_file(path).unwrap();
        Some(text)
    }
}

async fn settled(policy: Policy, body: &Value) -> Intake {
    let reply = ProviderReply::new(body.clone());
    let Ok(result) = reply.read(policy) else {
        panic!("not a result: {body}");
    };
    result
        .settle(&ResultHooks::default(), ResultKind::Result)
        .await
}

/// `value` with the sentence about the file taken out of the runner's note.
fn without_the_file(value: &Value) -> Value {
    match value {
        Value::String(text) => {
            let Some(at) = text.find(" The output is saved in ") else {
                return value.clone();
            };
            let end = at + text[at..].find(']').unwrap();
            json!([&text[..at], &text[end..]].concat())
        }
        Value::Array(items) => items.iter().map(without_the_file).collect(),
        Value::Object(members) => {
            let members = members.iter();
            Value::Object(
                members
                    .map(|(name, value)| (name.clone(), without_the_file(value)))
                    .collect(),
            )
        }
        other => other.clone(),
    }
}

#[tokio::test]
async fn a_result_with_a_file_differs_only_in_its_note() {
    let text = "a line\n".repeat(9_000);
    let more = "b".repeat(100);
    let part = |text: &str| json!({"type": "text", "text": text});
    let image = json!({"type": "image", "data": "AA==", "mimeType": "image/png",
        "width": 1, "height": 1, "alt": "a picture"});
    let unmeasured = json!({"type": "image", "data": "AA==", "mimeType": "image/png"});
    let v1 = |body: Value| (Format::V1, body);
    let older = |body: Value| (Format::Legacy, body);
    let both = format!("{text}{more}");
    let cases = [
        (
            v1(json!({"content": [part(&text), image, part(&more)],
            "structuredContent": {"full": text}, "isError": true, "errorCode": "failed"})),
            &both,
        ),
        (
            v1(json!({"content": [part(&text)], "output": "not for the model"})),
            &text,
        ),
        (older(json!(text)), &text),
        (
            older(json!({"output": text, "structuredContent": {"full": text}})),
            &text,
        ),
        (
            older(json!({"content": [part(&text), part(&more)], "data": 7})),
            &both,
        ),
        (
            older(json!({"content": [part(&text), unmeasured], "isError": true})),
            &text,
        ),
    ];
    let place = Place::new();
    for ((format, body), whole) in cases {
        let plain = settled(policy(true, format), &body).await;
        assert!(plain.cut.is_some(), "{format:?}");
        assert_eq!(place.take(), None);
        let saved = settled(place.saving(policy(true, format)), &body).await;
        assert_eq!(place.take().as_ref(), Some(whole), "{format:?}");
        assert_ne!(saved.recorded(), plain.recorded());
        assert_eq!(without_the_file(&saved.recorded()), plain.recorded());
        assert_eq!((saved.cut, saved.negotiated), (plain.cut, plain.negotiated));
        assert_eq!(
            saved.unnamed_digest(),
            Some(answer_digest(&plain.recorded()))
        );
    }
}

/// The longer note is part of what Claude Code's limit for a failed result counts.
#[tokio::test]
async fn the_longer_note_counts_toward_a_hosts_own_limit() {
    let place = Place::new();
    let text = "a line\n".repeat(3_000);
    for format in [Format::V1, Format::Legacy] {
        let host = claude_code(format);
        let body = json!({"content": [{"type": "text", "text": text}], "isError": true,
            "errorCode": "failed"});
        let plain = settled(host.clone(), &body).await;
        let saved = settled(place.saving(host.clone()), &body).await;
        assert_eq!(place.take().as_ref(), Some(&text), "{format:?}");
        let units = |intake: &Intake| {
            let parts = &intake.recorded()["result"]["content"];
            let parts = parts.as_array().unwrap().iter();
            let parts: Vec<_> = parts.map(|part| part["text"].as_str().unwrap()).collect();
            let limit = host.failed.unwrap().limit;
            limit.unit.measure(&parts.join(&limit.joiner))
        };
        let max = host.failed.unwrap().limit.max;
        assert!(units(&saved) <= max && units(&plain) <= max, "{format:?}");
        // The room for the name is taken from the tool's own text.
        assert!(units(&saved) > max - "a line\n".len(), "{format:?}");
        assert!(saved.cut.unwrap().bytes_omitted > plain.cut.unwrap().bytes_omitted);
    }

    // The same for a refusal, whose code and detail the host gets around the message.
    let refusal = Outcome::ProviderError {
        code: "command_failed".into(),
        message: text.clone(),
        detail: json!({"exit": 1}),
    };
    let host = claude_code(Format::V1);
    let saved = ToolFailure::refused(refusal)
        .settle(place.saving(host.clone()), &ResultHooks::default(), "call")
        .await;
    assert_eq!(place.take().as_ref(), Some(&text));
    let Outcome::ProviderError {
        message, detail, ..
    } = &saved.outcome
    else {
        panic!("{:?}", saved.outcome);
    };
    assert!(message.contains(" The output is saved in "), "{message}");
    assert_eq!(*detail, json!({"exit": 1}));
    let limit = host.failed.unwrap().limit;
    let shown = limit
        .unit
        .measure(&claude_code_refusal_text(&saved.outcome));
    assert!(shown <= limit.max, "{shown}");
}

/// A host whose limit has room for the note, but not for the name of a file.
#[tokio::test]
async fn a_note_without_room_for_the_name_leaves_no_file() {
    static LIMIT: std::sync::LazyLock<HostErrorLimit> =
        std::sync::LazyLock::new(|| HostErrorLimit::new(limit::HostUnit::Utf8Bytes, 150, "\n"));
    let place = Place::new();
    let host = Policy {
        succeeded: Some(&LIMIT),
        ..policy(true, Format::V1)
    };
    let body = json!({"content": [{"type": "text", "text": "a line\n".repeat(100)}]});
    let plain = settled(host.clone(), &body).await;
    let saved = settled(place.saving(host), &body).await;
    assert!(plain.cut.is_some());
    assert_eq!(saved.recorded(), plain.recorded());
    assert_eq!(saved.unnamed_digest(), None);
    assert_eq!(place.take(), None);
}

/// A refusal of the link between two computers holds no tool's text.
#[tokio::test]
async fn a_refusal_that_is_not_the_tools_own_is_not_saved() {
    let place = Place::new();
    let refusal = Outcome::ProviderError {
        code: "fed_peer_away".into(),
        message: "a line\n".repeat(9_000),
        detail: Value::Null,
    };
    let policy = place.saving(policy(true, Format::V1));
    let cut = ToolFailure::refused(refusal)
        .settle(policy, &ResultHooks::default(), "call")
        .await;
    assert!(cut.cut.is_some());
    assert_eq!(place.take(), None);
}
