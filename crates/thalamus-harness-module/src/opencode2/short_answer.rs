//! Answering a model request whose plugin still holds the session's last request.
//!
//! A model request appends to the one before it: the same system text and tools, the
//! same messages, and a few new ones after them. The plugin keeps what it sent last
//! time, and names it in its request for a step's surface (`held`): the plan
//! generation and the compaction view it was rendered under, the render epoch, the
//! newest stored message it covers, the numbers it would give the parts of the
//! messages appended since, counted from the request alone, and the first number still
//! free after them. When all of that is still
//! what is in force and those numbers are the plan's, the request needs nothing the
//! plugin doesn't hold except the plan's items for the appended messages. This module
//! decides that, and takes those items out of the plan the step built.
//!
//! The answer is `held: {same: true, tail: [...]}`, the plan items of the appended
//! messages, or `held: {same: false, why}`. With short answers on (always for OpenCode
//! 2; Pi's `pi.short_answers`) an answer that is the same leaves out the system text,
//! the tools and the plan, which the plugin holds; otherwise it carries everything as
//! before and the plugin only compares.
use cortexkit_compaction_view::render::PlanItem;
use serde_json::{json, Value};

use crate::neutral::plan::HostPlan;

/// Why a request's answer can't be cut down to the appended messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Differs {
    /// The session renders from no compaction plan; such a session is answered in full.
    NoPlan,
    /// A plan change is offered for install with this request.
    PlanOffered,
    /// The plan generation in force is another one.
    PlanChanged,
    /// The compaction view in force is another one.
    ViewChanged,
    /// The view's render epoch is another one.
    EpochChanged,
    /// The plan no longer holds the message the plugin's kept request ends with.
    ThroughNotPlanned,
    /// The plan doesn't reach the newest entry the plugin read: the host stored one the
    /// module hadn't read when it planned.
    LeafUnread,
    /// The plan inserts a message after it, or edits or leaves out a part of an appended
    /// message.
    TailEdited,
    /// The plan numbers the appended messages' parts differently from the plugin's count.
    /// OpenCode sends the reasoning of a reply that failed as plain text, which the
    /// plugin then counts and the plan doesn't.
    NumbersDiffer,
    /// The answer doesn't carry the plan the step built, item for item.
    PlanNotAnswered,
}

impl Differs {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Differs::NoPlan => "no_plan",
            Differs::PlanOffered => "plan_offered",
            Differs::PlanChanged => "plan_changed",
            Differs::ViewChanged => "view_changed",
            Differs::EpochChanged => "epoch_changed",
            Differs::ThroughNotPlanned => "through_not_planned",
            Differs::LeafUnread => "leaf_unread",
            Differs::TailEdited => "tail_edited",
            Differs::NumbersDiffer => "numbers_differ",
            Differs::PlanNotAnswered => "plan_not_answered",
        }
    }
}

/// The plan items of the messages a request appends to what its plugin holds, or why the
/// request must be answered in full. `held` is the request's `held` member, `surface`
/// the step's answer as built so far (its `generation`, `install`, `view_version` and
/// `render_epoch`), and `plan` the plan the request renders from.
pub(crate) fn tail<'a>(
    held: &Value,
    surface: &Value,
    plan: Option<&'a HostPlan>,
) -> Result<&'a [PlanItem], Differs> {
    let plan = plan.ok_or(Differs::NoPlan)?;
    if surface["install"] == true {
        return Err(Differs::PlanOffered);
    }
    // A member the plugin left out differs from any value the surface has. A session
    // whose provider has applied no view yet has no view version, which the plugin names
    // as null.
    let same = |member: &str, of: &str| held.get(member).is_some_and(|value| *value == surface[of]);
    if held["generation"].is_null() || !same("generation", "generation") {
        return Err(Differs::PlanChanged);
    }
    if !same("view", "view_version") {
        return Err(Differs::ViewChanged);
    }
    if !same("epoch", "render_epoch") {
        return Err(Differs::EpochChanged);
    }
    let through = held["through"].as_str().ok_or(Differs::ThroughNotPlanned)?;
    let at = plan
        .items
        .iter()
        .position(|item| matches!(item, PlanItem::Entry { mid, .. } if mid == through))
        .ok_or(Differs::ThroughNotPlanned)?;
    // A plugin that names the newest entry it read (`leaf`; Pi's extension does) needs a
    // plan that reaches it. An entry the host stored after the module read would be left
    // out of the joined request, and when it has no numbered part the numbers below
    // can't show that.
    if let Some(leaf) = held.get("leaf") {
        if leaf.as_str() != plan.through.as_deref() {
            return Err(Differs::LeafUnread);
        }
    }
    let tail = &plan.items[at + 1..];
    let untouched = tail.iter().all(|item| match item {
        PlanItem::Entry { mid, parts, .. } => {
            !plan.drop.contains_key(mid) && parts.iter().all(|part| part.replace.is_empty())
        }
        PlanItem::Insert { .. } => false,
    });
    if !untouched {
        return Err(Differs::TailEdited);
    }
    // The numbers of each appended message that has any, as the plan gives them and as
    // the plugin counted them.
    let planned = tail.iter().filter_map(|item| match item {
        PlanItem::Entry { mid, parts, .. } => {
            let tags: Vec<u64> = parts.iter().filter_map(|part| part.tag).collect();
            (!tags.is_empty()).then_some((mid.as_str(), tags))
        }
        PlanItem::Insert { .. } => None,
    });
    let counted = held["tail"].as_array().ok_or(Differs::NumbersDiffer)?;
    let counted = counted.iter().map(|message| {
        let tags: Option<Vec<u64>> = message["tags"]
            .as_array()
            .and_then(|tags| tags.iter().map(Value::as_u64).collect());
        (
            message["mid"].as_str().unwrap_or_default(),
            tags.unwrap_or_default(),
        )
    });
    // The plugin's next free number must be the plan's too: the plan may have numbered
    // a part of a message the request doesn't carry.
    if !planned.eq(counted) || held["next"].as_u64() != Some(plan.last_tag + 1) {
        return Err(Differs::NumbersDiffer);
    }
    Ok(tail)
}

/// The last `count` items of the plan `surface` carries (`plan.items`), which holds
/// `planned` items when it is the plan the step built.
///
/// The appended messages' items are taken from the answer, never from the plan the step
/// built: by now the answer's plan has lost the rides of the session's turn notes
/// (`Runner::answer_turn_notes`). The auth plugin places a turn note itself, and a ride
/// left on a tool part would have the plugin append the note's text to that tool result
/// as well, where it would stay in every later request.
fn answered_tail(surface: &Value, planned: usize, count: usize) -> Result<Vec<Value>, Differs> {
    let items = surface["plan"]["items"]
        .as_array()
        .filter(|items| items.len() == planned)
        .ok_or(Differs::PlanNotAnswered)?;
    Ok(items[planned - count..].to_vec())
}

/// Put the answer to the request's `held` member in `surface`. With `short` set, an
/// answer that is the same also drops what the plugin holds: the system text, the tools
/// and the plan.
pub(crate) fn answer(held: &Value, surface: &mut Value, plan: Option<&HostPlan>, short: bool) {
    let planned = plan.map_or(0, |plan| plan.items.len());
    let items =
        tail(held, surface, plan).and_then(|items| answered_tail(surface, planned, items.len()));
    match items {
        Ok(items) => {
            surface["held"] = json!({"same": true, "tail": items});
            if short {
                if let Some(members) = surface.as_object_mut() {
                    for held_by_plugin in ["system_text", "tools", "plan"] {
                        members.remove(held_by_plugin);
                    }
                }
            }
        }
        Err(differs) => surface["held"] = json!({"same": false, "why": differs.code()}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn entry(mid: &str, tags: &[u64]) -> PlanItem {
        let parts: Vec<Value> = tags
            .iter()
            .enumerate()
            .map(|(index, tag)| json!({"id": index.to_string(), "tag": tag, "prefix": true}))
            .collect();
        serde_json::from_value(json!({"item": "entry", "ordinal": 1, "mid": mid, "parts": parts}))
            .unwrap()
    }

    fn plan(items: Vec<PlanItem>) -> HostPlan {
        HostPlan {
            items,
            drop: BTreeMap::new(),
            through: Some("msg_c".into()),
            last_tag: 9,
        }
    }

    fn surface() -> Value {
        json!({"managed": true, "generation": 4, "view_version": 7, "render_epoch": 3,
            "system_text": "text", "tools": [{"name": "board"}], "plan": {"items": []}})
    }

    /// [`surface`] carrying `plan`, as a step's answer carries the plan it built.
    fn answering(plan: &HostPlan) -> Value {
        let mut surface = surface();
        surface["plan"] = serde_json::to_value(plan).unwrap();
        surface
    }

    fn held() -> Value {
        json!({"generation": 4, "view": 7, "epoch": 3, "through": "msg_a", "next": 10,
            "tail": [{"mid": "msg_b", "tags": [6, 7]}, {"mid": "msg_c", "tags": [8, 9]}]})
    }

    fn three() -> HostPlan {
        plan(vec![
            entry("msg_a", &[5]),
            entry("msg_b", &[6, 7]),
            entry("msg_c", &[8, 9]),
        ])
    }

    /// A plugin that holds the request through a message is answered the plan's items
    /// for the messages after it, and with short answers on, nothing it already holds.
    #[test]
    fn a_plugin_that_holds_the_request_is_answered_its_appended_items() {
        let plan = three();
        assert_eq!(tail(&held(), &surface(), Some(&plan)), Ok(&plan.items[1..]));
        let mut shadowed = answering(&plan);
        answer(&held(), &mut shadowed, Some(&plan), false);
        assert_eq!(
            shadowed["held"],
            json!({"same": true, "tail": &plan.items[1..]})
        );
        assert!(
            shadowed["system_text"].is_string() && shadowed["plan"].is_object(),
            "without short answers the answer carries everything as before"
        );
        let mut short = answering(&plan);
        answer(&held(), &mut short, Some(&plan), true);
        assert_eq!(short["held"], shadowed["held"]);
        for held_by_plugin in ["system_text", "tools", "plan"] {
            assert!(short.get(held_by_plugin).is_none(), "{held_by_plugin}");
        }
        assert_eq!(
            short["generation"], 4,
            "what says which surface it is stays"
        );
        // A request that appends nothing has an empty tail.
        let mut at_the_end = held();
        at_the_end["through"] = json!("msg_c");
        at_the_end["tail"] = json!([]);
        assert_eq!(
            tail(&at_the_end, &surface(), Some(&plan)),
            Ok(&plan.items[3..])
        );
    }

    /// A turn note lands on a tool result as a ride, and the auth plugin places it. By
    /// the time the request's `held` member is answered, the note's ride has been taken
    /// out of the answer's plan, and the appended items must not bring it back: the
    /// plugin appends every ride it is given to its tool result.
    #[test]
    fn a_turn_notes_ride_taken_out_of_the_answers_plan_is_not_among_the_appended_items() {
        let mut plan = three();
        let noted: PlanItem = serde_json::from_value(json!({"item": "entry", "ordinal": 3,
            "mid": "msg_c", "parts": [
                {"id": "0", "tag": 8, "prefix": true},
                {"id": "1", "tag": 9, "prefix": true, "rides": [
                    {"index": 0, "sender": "magic-context", "send_id": "note-1",
                        "text_bytes": 11},
                    {"index": 1, "sender": "prefrontal-core", "send_id": "send-1",
                        "text_bytes": 19}]}]}))
        .unwrap();
        plan.items[2] = noted;
        for short in [false, true] {
            let mut answered = answering(&plan);
            // What `Runner::answer_turn_notes` leaves of the part's rides.
            let rides = answered["plan"]["items"][2]["parts"][1]["rides"]
                .as_array_mut()
                .unwrap();
            assert_eq!(rides.remove(0)["send_id"], "note-1");
            answer(&held(), &mut answered, Some(&plan), short);
            assert_eq!(answered["held"]["same"], true, "{answered}");
            let rides = &answered["held"]["tail"][1]["parts"][1]["rides"];
            assert_eq!(
                rides.as_array().map(Vec::len),
                Some(1),
                "short={short}: the appended items carry {rides}"
            );
            assert_eq!(rides[0]["send_id"], "send-1");
        }
        // An answer that doesn't carry the step's plan item for item is answered in full.
        let mut other = surface();
        answer(&held(), &mut other, Some(&plan), true);
        assert_eq!(
            other["held"],
            json!({"same": false, "why": "plan_not_answered"})
        );
        assert!(other["plan"].is_object() && other["system_text"].is_string());
    }

    /// Anything the plugin's kept request wasn't rendered under is answered in full, and
    /// says why. Short answers leave such an answer whole.
    #[test]
    fn a_plugin_that_holds_something_else_is_answered_in_full() {
        let plan = three();
        let differs = |held: Value, surface: Value, plan: Option<&HostPlan>| {
            let why = tail(&held, &surface, plan).unwrap_err();
            let mut answered = surface.clone();
            answer(&held, &mut answered, plan, true);
            assert_eq!(answered["held"], json!({"same": false, "why": why.code()}));
            assert_eq!(answered["system_text"], surface["system_text"]);
            assert_eq!(answered["plan"], surface["plan"]);
            why
        };
        let with = |member: &str, value: Value| {
            let mut held = held();
            held[member] = value;
            held
        };
        assert_eq!(differs(held(), surface(), None), Differs::NoPlan);
        let mut offered = surface();
        offered["install"] = json!(true);
        assert_eq!(differs(held(), offered, Some(&plan)), Differs::PlanOffered);
        assert_eq!(
            differs(with("generation", json!(3)), surface(), Some(&plan)),
            Differs::PlanChanged
        );
        assert_eq!(
            differs(with("view", json!(6)), surface(), Some(&plan)),
            Differs::ViewChanged
        );
        assert_eq!(
            differs(with("view", Value::Null), surface(), Some(&plan)),
            Differs::ViewChanged
        );
        // A session with no view applied yet: null is what both sides say.
        let mut unviewed = surface();
        unviewed["view_version"] = Value::Null;
        assert!(tail(&with("view", Value::Null), &unviewed, Some(&plan)).is_ok());
        assert_eq!(
            differs(held(), unviewed.clone(), Some(&plan)),
            Differs::ViewChanged
        );
        let mut silent = held();
        silent.as_object_mut().unwrap().remove("view");
        assert_eq!(differs(silent, unviewed, Some(&plan)), Differs::ViewChanged);
        assert_eq!(
            differs(with("epoch", json!(2)), surface(), Some(&plan)),
            Differs::EpochChanged
        );
        assert_eq!(
            differs(with("through", json!("msg_x")), surface(), Some(&plan)),
            Differs::ThroughNotPlanned
        );
        assert_eq!(
            differs(
                json!({"generation": 4, "view": 7, "epoch": 3}),
                surface(),
                Some(&plan)
            ),
            Differs::ThroughNotPlanned
        );
    }

    /// The plugin's count must be the plan's numbers, message by message. A reply that
    /// failed while reasoning is where they part: OpenCode sends that reasoning as text,
    /// the plugin counts it, and every number after it is one too high.
    #[test]
    fn a_count_that_is_not_the_plans_numbers_is_answered_in_full() {
        let plan = three();
        let counted = |numbers: Value| {
            let mut held = held();
            held["tail"] = numbers;
            tail(&held, &surface(), Some(&plan)).map(<[PlanItem]>::len)
        };
        assert_eq!(
            counted(json!([{"mid": "msg_b", "tags": [6, 7]}, {"mid": "msg_c", "tags": [8, 9]}])),
            Ok(2)
        );
        for wrong in [
            json!([{"mid": "msg_b", "tags": [6, 7, 8]}, {"mid": "msg_c", "tags": [9, 10]}]),
            json!([{"mid": "msg_b", "tags": [6, 7]}]),
            json!([{"mid": "msg_b", "tags": [6, 7]}, {"mid": "msg_x", "tags": [8, 9]}]),
            json!([{"mid": "msg_b", "tags": [6, 7]}, {"mid": "msg_c", "tags": [8, 9]}, {"mid": "msg_d", "tags": [10]}]),
            json!([{"mid": "msg_b", "tags": ["6", 7]}, {"mid": "msg_c", "tags": [8, 9]}]),
            json!("none"),
            Value::Null,
        ] {
            assert_eq!(
                counted(wrong.clone()),
                Err(Differs::NumbersDiffer),
                "{wrong}"
            );
        }
        // The count must also end where the plan's numbers end.
        for next in [json!(9), json!(11), Value::Null] {
            let mut held = held();
            held["next"] = next.clone();
            assert_eq!(
                tail(&held, &surface(), Some(&plan)).map(<[PlanItem]>::len),
                Err(Differs::NumbersDiffer),
                "{next}"
            );
        }
        // A message with no numbered part is in neither list.
        let mut unnumbered = three();
        unnumbered.items.push(entry("msg_d", &[]));
        assert_eq!(
            tail(&held(), &surface(), Some(&unnumbered)).map(<[PlanItem]>::len),
            Ok(3)
        );
    }

    /// A view that edits, leaves out or inserts something after the kept request's last
    /// message is rendered in full: the plugin numbers appended messages but edits none.
    #[test]
    fn a_plugin_whose_newest_entry_the_plan_does_not_reach_is_answered_in_full() {
        let plan = three();
        // `plan()` plans through msg_c.
        let mut held = held();
        held["leaf"] = json!("msg_c");
        let mut surface = answering(&plan);
        answer(&held, &mut surface, Some(&plan), true);
        assert_eq!(surface["held"]["same"], true, "{}", surface["held"]);
        // An entry with no numbered part the host stored after the module read.
        held["leaf"] = json!("msg_d");
        let mut surface = answering(&plan);
        answer(&held, &mut surface, Some(&plan), true);
        assert_eq!(
            surface["held"],
            json!({"same": false, "why": "leaf_unread"})
        );
        assert!(
            surface.get("plan").is_some(),
            "an answer in full keeps its plan"
        );
    }

    #[test]
    fn an_edited_tail_is_answered_in_full() {
        let mut replaced = three();
        if let PlanItem::Entry { parts, .. } = &mut replaced.items[2] {
            parts[0].replace =
                serde_json::from_value(json!([{"field": "text", "value": "shorter"}])).unwrap();
        }
        assert_eq!(
            tail(&held(), &surface(), Some(&replaced)),
            Err(Differs::TailEdited)
        );
        let mut dropped = three();
        dropped.drop.insert("msg_b".into(), vec!["0".into()]);
        assert_eq!(
            tail(&held(), &surface(), Some(&dropped)),
            Err(Differs::TailEdited)
        );
        // A part left out of a message the plugin already holds changes nothing appended.
        let mut dropped_before = three();
        dropped_before.drop.insert("msg_a".into(), vec!["0".into()]);
        assert!(tail(&held(), &surface(), Some(&dropped_before)).is_ok());
        let mut inserted = three();
        inserted.items.insert(
            2,
            serde_json::from_value(
                json!({"item": "insert", "id": "ins_1", "role": "user", "texts": ["a summary"]}),
            )
            .unwrap(),
        );
        assert_eq!(
            tail(&held(), &surface(), Some(&inserted)),
            Err(Differs::TailEdited)
        );
    }
}
