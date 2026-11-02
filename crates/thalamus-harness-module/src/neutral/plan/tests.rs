use ck_contract_draft::read::Role;
use ck_contract_draft::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use compaction_view::render::PlanItem;

use super::host_plan;
use crate::neutral::{number, opencode1, Known};

fn entries() -> Vec<ck_contract_draft::read::Entry> {
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "t1", "type": "text", "text": "old question"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "x1", "type": "text", "text": "old answer"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "t2", "type": "text", "text": "keep"},
                         {"id": "t3", "type": "text", "text": "drop me"}]}),
        json!({"info": {"id": "a2", "role": "assistant", "time": {"created": 4}, "finish": "stop"},
               "parts": [{"id": "ss", "type": "step-start"},
                         {"id": "x2", "type": "text", "text": "answer"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(20, &mut entries);
    entries
}

#[test]
fn a_view_becomes_items_with_the_parts_it_drops_named() {
    let entries = entries();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: "a1".into(),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage {
                        id: "head".into(),
                        role: Role::User,
                        texts: vec!["what came before".into()],
                    },
                },
            ),
            Edit::new(
                1,
                EditOp::Drop {
                    mid: "u2".into(),
                    part: Some("t3".into()),
                },
            ),
        ],
    );
    let plan = host_plan(&entries, Some(&view), 20).unwrap();
    let wire = serde_json::to_value(&plan).unwrap();
    let items: Vec<(&str, &str)> = wire["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            let name = item["mid"].as_str().or(item["id"].as_str()).unwrap();
            (item["item"].as_str().unwrap(), name)
        })
        .collect();
    assert_eq!(
        items,
        [("insert", "head"), ("entry", "u2"), ("entry", "a2")]
    );
    assert_eq!(
        wire["drop"],
        json!({"u2": ["t3"]}),
        "the step marker isn't named"
    );
    assert_eq!(wire["through"], "a2");
    assert_eq!(wire["last_tag"], 25);
    let kept: Vec<Value> = wire["items"][1]["parts"].as_array().unwrap().clone();
    assert_eq!(kept, [json!({"id": "t2", "tag": 23, "prefix": true})]);
}

#[test]
fn with_no_view_everything_is_kept_and_an_empty_session_counts_from_the_checkpoint() {
    let entries = entries();
    let plan = host_plan(&entries, None, 20).unwrap();
    assert_eq!(plan.items.len(), 4);
    assert!(plan.drop.is_empty());
    // A part the view drops still holds its number, so newer parts never reuse it.
    let last = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "a2".into(),
                part: Some("x2".into()),
            },
        )],
    );
    let plan = host_plan(&entries, Some(&last), 20).unwrap();
    // A message left with no part is left out whole, step marker and all.
    let named: Vec<&str> = plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.as_str()),
            PlanItem::Insert { .. } => None,
        })
        .collect();
    assert_eq!(named, ["u1", "a1", "u2"]);
    assert_eq!(plan.last_tag, 25);
    let empty = host_plan(&[], None, 7).unwrap();
    assert_eq!(
        (empty.items.len(), empty.through, empty.last_tag),
        (0, None, 7)
    );
}
