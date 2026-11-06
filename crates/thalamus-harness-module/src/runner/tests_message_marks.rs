//! llm-runner `message_marks`: a send may say whose words it carries (`speaks_for`) or
//! that it is the sending module's own automatic message (`notice`). The marks are
//! checked against the identities the daemon attested on the route, refused before
//! anything is written, kept with the send's record and served beside the sender of the
//! message the send wrote, never inside it.
use super::tests::owner;
use super::*;

/// A runner that doesn't declare the group refuses either mark by name, as an older
/// runner's strict decoding would.
#[test]
fn a_runner_without_the_group_refuses_each_mark_by_name() {
    let groups: Vec<&str> = GROUPS_PI
        .iter()
        .copied()
        .filter(|group| *group != groups::MESSAGE_MARKS)
        .collect();
    for (marks, field) in [
        (json!({"speaks_for": {"agent_id": "agent-a"}}), "speaks_for"),
        (json!({"notice": true}), "notice"),
        (json!({"notice": false}), "notice"),
    ] {
        let refused =
            super::send::message_marks(&owner(), &groups, marks.as_object().unwrap()).unwrap_err();
        assert_eq!(refused.detail.unwrap()["field"], field, "{marks}");
    }
    assert_eq!(
        super::send::message_marks(&owner(), &groups, &Map::new()).unwrap(),
        Default::default()
    );
}
