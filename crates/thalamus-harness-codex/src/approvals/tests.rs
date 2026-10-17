use super::*;
use crate::protocol::{Event, Reader};

/// Every reverse request in `fixtures/reverse.jsonl`, decoded by the protocol reader and
/// answered with `refusal`, must pass the reader's reply checks and approve nothing.
#[test]
fn every_approval_and_question_request_is_denied() {
    let mut reader = Reader::new(std::io::empty());
    let mut kinds = Vec::new();
    for line in include_str!("../../fixtures/reverse.jsonl").lines() {
        let record: Value = serde_json::from_str(line).unwrap();
        if record["direction"] != "out" {
            continue;
        }
        let Event::ServerRequest { id, kind, params } =
            reader.decode(record["message"].clone()).unwrap()
        else {
            panic!("not a reverse request: {record}");
        };
        let reply = refusal(&kind, &params);
        reader.reply_to_server(&id, reply.clone()).unwrap();
        match kind {
            ReverseKind::CommandApproval | ReverseKind::FileApproval => {
                assert_eq!(
                    reply,
                    json!({"decision": "decline"}),
                    "{kind:?} was not declined"
                )
            }
            ReverseKind::McpElicitation => assert_eq!(reply["action"], "decline"),
            ReverseKind::PermissionsApproval => {
                assert_eq!(reply, json!({"permissions": {}, "scope": "turn"}))
            }
            ReverseKind::UserInput => {
                assert_eq!(
                    reply,
                    json!({"answers": {"q": {"answers": [REFUSAL_REASON]}}})
                )
            }
        }
        kinds.push(kind);
    }
    assert_eq!(kinds.len(), 5);
}

#[test]
fn every_question_gets_the_refusal_and_none_is_left_unanswered() {
    let params = json!({"questions": [{"id": "a", "question": "?"}, {"id": "b", "question": "?"}]});
    assert_eq!(
        refusal(&ReverseKind::UserInput, &params),
        json!({"answers": {
            "a": {"answers": [REFUSAL_REASON]},
            "b": {"answers": [REFUSAL_REASON]},
        }})
    );
    assert!(REFUSAL_REASON.starts_with("Refused:"));
}
