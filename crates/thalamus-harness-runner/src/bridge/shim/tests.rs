use super::*;
use serde_json::json;

#[test]
fn arbitrary_part_and_insertion_edits_round_trip() {
    for value in [
        json!({"op":"replace_part","mid":"m1","part":2,"value":{"type":"tool","callID":"c1","state":{"output":"short"}}}),
        json!({"op":"insert","anchor_mid":"m1","position":"before","messages":[]}),
        json!({"op":"insert","anchor_mid":"m1","position":"after","messages":[]}),
    ] {
        let edit: Edit = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(edit).unwrap(), value);
    }
    assert!(serde_json::from_value::<Edit>(
        json!({"op":"insert","anchor_mid":"m1","position":"around","messages":[]})
    )
    .is_err());
}
