use super::{model_role, OpencodeOrder, Value};
use crate::runner::store::entry_codec::opencode2::DELIVERY_KEY;
use cortexkit_role_llm_runner::delivery_order::modes::STEER;
use std::collections::{BTreeMap, HashSet};

fn is_join(row: &Value) -> bool {
    let delivery = &row["metadata"][DELIVERY_KEY];
    delivery["mode"] == STEER
        && delivery["delivery_id"]
            .as_str()
            .is_some_and(|id| id.ends_with(":join"))
}

/// Keep the native neighborhood of the new rows. `older` is the part of the descending
/// page below the stored boundary; `fresh` has already been turned oldest first.
pub(super) fn read(
    older: &[Value],
    boundary: Option<&Value>,
    fresh: &[Value],
) -> Option<OpencodeOrder> {
    if !fresh.iter().any(is_join) {
        return None;
    }
    let mut mids = Vec::new();
    let mut seen = HashSet::new();
    let mut previous = None;
    for row in older.iter().rev().chain(boundary) {
        let mid = row["id"].as_str()?;
        if !seen.insert(mid) {
            return None;
        }
        mids.push(mid.to_owned());
        previous = preceding_model(row, mid, previous);
    }
    let mut steer_after = BTreeMap::new();
    for row in fresh {
        let mid = row["id"].as_str()?;
        if !seen.insert(mid) {
            return None;
        }
        mids.push(mid.to_owned());
        if let Some(before) = previous.filter(|_| is_join(row)) {
            steer_after.insert(mid.to_owned(), before.to_owned());
        }
        previous = preceding_model(row, mid, previous);
    }
    (!steer_after.is_empty()).then_some(OpencodeOrder { mids, steer_after })
}

fn preceding_model<'a>(row: &Value, mid: &'a str, previous: Option<&'a str>) -> Option<&'a str> {
    match row["type"].as_str() {
        // The next prompt may start a separate turn rather than join the last one.
        Some("idle") => None,
        // Switch notes and system rows do not start a turn.
        Some("model-switched" | "location-switched" | "system") => previous,
        _ if model_role(row).is_some() => Some(mid),
        _ => previous,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn steer() -> Value {
        json!({"id":"late", "type":"user", "metadata":{
            (DELIVERY_KEY): {"mode":STEER, "delivery_id":"llmr:test:join"}
        }})
    }

    #[test]
    fn opencode_steer_order_reads_the_stored_reply_and_older_starters_in_native_order() {
        let older = [
            json!({"id":"successor", "type":"user"}),
            json!({"id":"idle", "type":"idle"}),
            json!({"id":"earlier", "type":"user"}),
        ];
        let boundary = json!({"id":"successor-reply", "type":"assistant"});
        let order = read(&older, Some(&boundary), &[steer()]).unwrap();
        assert_eq!(
            order.mids,
            ["earlier", "idle", "successor", "successor-reply", "late"]
        );
        assert_eq!(order.steer_after["late"], "successor-reply");
    }

    #[test]
    fn opencode_steer_order_does_not_infer_a_join_across_idle() {
        let boundary = json!({"id":"reply", "type":"assistant"});
        let fresh = [
            json!({"id":"idle", "type":"idle"}),
            json!({"id":"switch", "type":"model-switched"}),
            steer(),
        ];
        assert!(read(&[], Some(&boundary), &fresh).is_none());
    }
}
