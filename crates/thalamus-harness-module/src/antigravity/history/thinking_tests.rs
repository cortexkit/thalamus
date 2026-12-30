//! The model's thinking is read apart from a step's body, which stays as it was.
use super::*;
use rusqlite::params;

/// A step of Antigravity 1.6.1 with thinking, words and a tool call, from an end-to-end test
/// with a local upstream, without its metadata. `digest` is the digest a build that didn't
/// know the thinking recorded for it.
struct Recorded {
    decoder: Arc<Decoder>,
    idx: i64,
    payload: Vec<u8>,
    digest: String,
}

fn recorded() -> Recorded {
    let fixture: Value =
        serde_json::from_str(include_str!("agent-1.6.1-thinking-step.json")).unwrap();
    let decode = |value: &Value| STANDARD.decode(value.as_str().unwrap()).unwrap();
    let descriptors: Vec<_> = fixture["descriptors"]
        .as_array()
        .unwrap()
        .iter()
        .map(decode)
        .collect();
    Recorded {
        decoder: Arc::new(Decoder::from_binary(&descriptors.join(&0)).unwrap()),
        idx: fixture["index"].as_i64().unwrap(),
        payload: decode(&fixture["payload"]),
        digest: fixture["digest"].as_str().unwrap().to_owned(),
    }
}

const THOUGHT: &str = "The person wants an echo. One call is enough.";
/// What the agent leaves of a model step it empties: its type and the status for that.
const EMPTIED: &[u8] = &[8, MODEL_STEP as u8, 32, STEP_CLEARED as u8];

#[test]
fn antigravity_thinking_leaves_the_steps_digest_and_parts_alone() {
    let step = recorded();
    let decoded = step.decoder.step(&step.payload).unwrap();
    let body = body(mid(step.idx), &step.payload, &decoded).unwrap();
    assert_eq!(
        crate::runner::store::harness_content::entry_digest(&body),
        step.digest
    );
    assert!(!body.to_string().contains("One call is enough."), "{body}");
    let parts = body["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 2, "{body}");
    assert_eq!(parts[0]["text"], "I will echo the third text.");
    assert_eq!(parts[1]["functionCall"]["name"], "mcp_thalamus_echo");
}

#[test]
fn antigravity_thinking_is_read_from_the_step_or_its_saved_copy() {
    let step = recorded();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("chat.db");
    let agent = Connection::open(&file).unwrap();
    agent
        .execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB)")
        .unwrap();
    let put = |idx: i64, payload: &[u8]| {
        agent
            .execute(
                "INSERT OR REPLACE INTO steps VALUES (?1, ?2)",
                params![idx, payload],
            )
            .unwrap();
    };
    let journal = Journal::new(file, step.decoder.clone(), StepNames::plain());
    let read = |idx: i64| journal.point(idx).unwrap().unwrap();
    put(0, &step.payload);
    let body = read(0);
    assert_eq!(journal.thinking(&body).unwrap().as_deref(), Some(THOUGHT));

    // Emptied after it was saved: the copy has it. Emptied before: there is nothing to serve.
    assert_eq!(journal.keep().unwrap(), 0);
    put(0, EMPTIED);
    assert_eq!(read(0), body);
    assert_eq!(journal.thinking(&body).unwrap().as_deref(), Some(THOUGHT));
    put(1, EMPTIED);
    assert_eq!(journal.thinking(&read(1)).unwrap(), None);

    // A step without any, and a body that is no longer the stored one.
    put(2, &[8, MODEL_STEP as u8, 32, STEP_DONE as u8]);
    let plain = read(2);
    assert_eq!(journal.thinking(&plain).unwrap(), None);
    put(2, &step.payload);
    assert_eq!(journal.thinking(&plain).unwrap(), None);

    // Whoever read the bodies together gets the thinking without another read.
    let page = journal.messages(&[&mid(0), &mid(2)]).unwrap();
    put(2, EMPTIED);
    drop(agent);
    std::fs::remove_file(journal.file.clone()).unwrap();
    for body in page.values() {
        assert_eq!(journal.thinking(body).unwrap().as_deref(), Some(THOUGHT));
    }
}

#[test]
fn antigravity_thinking_of_the_steps_read_last_is_held_within_bounds() {
    let mut thoughts = Thoughts::default();
    for step in 0..Thoughts::STEPS + 10 {
        thoughts.hold(&step.to_string(), None);
    }
    assert_eq!(thoughts.held.len(), Thoughts::STEPS);
    assert!(!thoughts.held.contains_key("9") && thoughts.held.contains_key("10"));
    let third = "x".repeat(Thoughts::BYTES / 3);
    for step in ["a", "a", "b", "c", "d"] {
        thoughts.hold(step, Some(third.clone()));
    }
    assert_eq!(thoughts.order, ["b", "c", "d"]);
    assert_eq!(thoughts.held.len(), 3);
    assert_eq!(thoughts.bytes, 3 * third.len());
    thoughts.hold("too long", Some("x".repeat(Thoughts::BYTES + 1)));
    assert_eq!((thoughts.held.len(), thoughts.bytes), (0, 0));
}
