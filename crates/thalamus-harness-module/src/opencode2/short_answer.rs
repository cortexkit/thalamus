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
//! messages, or `held: {same: false, why}`. An answer that is the same leaves out the
//! system text, the tools and the plan, which the plugin holds. The endpoint decides
//! with [`tail`] before it converts the plan, so a request answered short converts only
//! its appended items. A session with no compaction plan has no numbers and no items:
//! it is answered short, with an empty `tail`, on the rule in [`unplanned`], and with the
//! sends riding the appended messages' tool results by call (`rides`), which the plugin
//! appends to those results as it does a tool call's own answer's.
use cortexkit_compaction_view::render::PlanItem;
use serde_json::{json, Value};

use crate::neutral::plan::HostPlan;

/// Why a request's answer can't be cut down to the appended messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Differs {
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
    /// message. In a session with no compaction plan: the signed floor leaves out a part
    /// of an appended message.
    TailEdited,
    /// The plan numbers the appended messages' parts differently from the plugin's count.
    /// OpenCode sends the reasoning of a reply that failed as plain text, which the
    /// plugin then counts and the plan doesn't.
    NumbersDiffer,
    /// The request's tools aren't the ones the plugin's kept request went out with. A run
    /// with structured output adds a tool its next run drops, under the same plan
    /// generation, so the generation alone can't tell.
    ToolsChanged,
}

impl Differs {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Differs::PlanOffered => "plan_offered",
            Differs::PlanChanged => "plan_changed",
            Differs::ViewChanged => "view_changed",
            Differs::EpochChanged => "epoch_changed",
            Differs::ThroughNotPlanned => "through_not_planned",
            Differs::LeafUnread => "leaf_unread",
            Differs::TailEdited => "tail_edited",
            Differs::NumbersDiffer => "numbers_differ",
            Differs::ToolsChanged => "tools_changed",
        }
    }
}

/// A short digest of the tools a surface carries, which an answer in full names as
/// `tools_digest` and a plugin echoes back as `held.tools` with the request it kept.
/// It hashes the tools' JSON as this build serializes it. Only the module computes it,
/// so it needs to be stable within one build only. A build that serializes the same
/// tools differently (its key order, a new member) gives another digest after a
/// restart; the request is then answered in full once, which sends the same bytes.
pub(crate) fn tools_digest(tools: &Value) -> String {
    let bytes = serde_json::to_vec(tools).unwrap_or_default();
    cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes)[..16].to_owned()
}

/// Whether the tools the plugin's kept request went out with (`held.tools`) are the
/// surface's. A plugin that names none (Pi's extension, and plugins from before this
/// member) gets no check.
fn tools_differ(held: &Value, surface: &Value) -> bool {
    held.get("tools")
        .is_some_and(|digest| digest.as_str() != Some(tools_digest(&surface["tools"]).as_str()))
}

/// The plan items of the messages a request appends to what its plugin holds, or why the
/// request must be answered in full. `held` is the request's `held` member, `surface`
/// the step's answer as built so far (its `generation`, `install`, `view_version`,
/// `render_epoch` and, for a session with no compaction plan, `ride_plan`), and `plan`
/// the plan the request renders from, `None` for a session whose plan names no
/// compaction provider ([`unplanned`]).
pub(crate) fn tail<'a>(
    held: &Value,
    surface: &Value,
    plan: Option<&'a HostPlan>,
) -> Result<&'a [PlanItem], Differs> {
    let Some(plan) = plan else {
        return unplanned(held, surface).map(|_| &[][..]);
    };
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
    if tools_differ(held, surface) {
        return Err(Differs::ToolsChanged);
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
    let mids = tail.iter().filter_map(|item| match item {
        PlanItem::Entry { mid, .. } => Some(mid.as_str()),
        PlanItem::Insert { .. } => None,
    });
    if !untouched || appends_left_out(held, surface, mids) {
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

/// Whether the request would append a message that no request carries: a reply that a person
/// stopped or a restart cut (`excluded_message_ids`). `appended` are the messages after the
/// kept request. The plugin learns of a new one from this answer, when it has put the appended
/// messages together already, so it refuses a short answer over one. One that already had text
/// also shows in the numbers; a reply stopped before its first word has none.
fn appends_left_out<'a>(
    held: &Value,
    surface: &Value,
    appended: impl Iterator<Item = &'a str>,
) -> bool {
    let Some(left_out) = surface["excluded_message_ids"].as_array() else {
        return false;
    };
    let left_out: Vec<&str> = left_out.iter().filter_map(Value::as_str).collect();
    // OpenCode 2's plan doesn't list such a message, but OpenCode's ids are in time order.
    let of_opencode = |mid: &str| mid.starts_with("msg_");
    let through = held["through"].as_str().filter(|mid| of_opencode(mid));
    let after = |mid: &&str| through.is_some_and(|through| of_opencode(mid) && *mid > through);
    left_out.iter().any(after) || appended.into_iter().any(|mid| left_out.contains(&mid))
}

/// Whether the plugin's kept request still leads a request of a session with no
/// compaction plan, and if so the appended messages the session's sends ride. Its messages
/// go out as OpenCode hands them over, with no view and no numbers, so only two things can
/// make a joined request differ from one rendered in full: another plan generation (other
/// system text and tools, or a change offered for install), and the rides-only plan
/// (`ride_plan`: the sends riding tool results, and the parts the signed floor leaves out)
/// reaching a message the request appends. The plugin applied that plan to every message
/// it already holds when it rendered them. A send riding an appended message's tool result
/// reaches the plugin by its call (`rides`), as a tool call's own answer does; a part the
/// floor leaves out of one only comes with an answer in full. The plugin lists the
/// appended messages' ids in `tail`, with no numbers.
fn unplanned(held: &Value, surface: &Value) -> Result<Vec<String>, Differs> {
    if surface["install"] == true {
        return Err(Differs::PlanOffered);
    }
    if held["generation"].is_null() || held["generation"] != surface["generation"] {
        return Err(Differs::PlanChanged);
    }
    if tools_differ(held, surface) {
        return Err(Differs::ToolsChanged);
    }
    if !held["through"].is_string() {
        return Err(Differs::ThroughNotPlanned);
    }
    let appended: Vec<&str> = held["tail"]
        .as_array()
        .ok_or(Differs::TailEdited)?
        .iter()
        .map(|message| message["mid"].as_str().ok_or(Differs::TailEdited))
        .collect::<Result<_, _>>()?;
    let rides = &surface["ride_plan"];
    let mut dropped = rides["drop"]
        .as_object()
        .into_iter()
        .flat_map(|drop| drop.keys().map(String::as_str));
    if dropped.any(|mid| appended.contains(&mid))
        || appends_left_out(held, surface, appended.iter().copied())
    {
        return Err(Differs::TailEdited);
    }
    let ridden: Vec<String> = rides["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["mid"].as_str())
        .filter(|mid| appended.contains(mid))
        .map(str::to_owned)
        .collect();
    Ok(ridden)
}

/// Put the answer to the request's `held` member in `surface`: the appended messages'
/// plan items as the answer carries them (their turn notes' rides already taken out:
/// the auth plugin places a note itself, and the plugin appends every ride it is given
/// to its tool result, where it would stay in every later request), or why the request
/// is answered in full. An answer that is the same also drops the system text, the
/// tools (and their digest) and the rides-only plan, which the plugin holds;
/// [`plan_and_notes`] never put the plan in it.
pub(crate) fn answer(surface: &mut Value, held: Result<Value, Differs>) {
    match held {
        Ok(mut same) => {
            same["same"] = json!(true);
            surface["held"] = same;
            if let Some(members) = surface.as_object_mut() {
                for held_by_plugin in ["system_text", "tools", "tools_digest", "plan", "ride_plan"]
                {
                    members.remove(held_by_plugin);
                }
            }
        }
        Err(differs) => surface["held"] = json!({"same": false, "why": differs.code()}),
    }
}

/// Why [`plan_and_notes`] could not build its part of an answer.
pub(crate) enum Unanswered {
    /// The plan could not be converted to JSON.
    Convert,
    /// The messages that no request carries could not be read.
    LeftOut,
    /// The session's turn notes could not be read.
    TurnNotes(crate::Error),
    /// The sends riding the appended messages' tool results could not be read.
    Rides(crate::Error),
}

/// Puts in `answer`, a step's answer as built so far, the session's turn notes and as
/// much of `plan` (the plan the request renders from) as the plugin lacks. `held` is the
/// request's `held` member, for a plugin that still holds the session's last request.
///
/// When what it holds still stands ([`tail`]), the answer gets no plan: the result is the
/// plan items of the messages the request appends, for [`answer`]. Otherwise the answer
/// gets the whole plan, and the result is why it can't be short, or `None` when the
/// request names nothing held. The choice comes first, so a request answered short
/// never pays for converting the whole plan. Either way every note a ride of the whole
/// plan names is listed, and the notes' rides are taken out of the items sent. A
/// session with no plan lists the notes of the rides-only plan the answer carries. With
/// `rides_by_call`, a send riding an appended message's tool result goes with a short
/// answer by its call; without it (an extension that can't take them) such a request is
/// answered in full.
pub(crate) fn plan_and_notes(
    runner: &crate::runner::Runner,
    reference: &str,
    answer: &mut Value,
    held: Option<&Value>,
    plan: Option<&HostPlan>,
    model: Option<&str>,
    rides_by_call: bool,
) -> Result<Option<Result<Value, Differs>>, Unanswered> {
    runner
        .answer_message_exclusions(reference, answer)
        .map_err(|_| Unanswered::LeftOut)?;
    let Some(plan) = plan else {
        let reached = held.map(|held| unplanned(held, answer));
        runner
            .answer_turn_notes(reference, answer, model)
            .map_err(Unanswered::TurnNotes)?;
        let Some(Ok(reached)) = reached else {
            return Ok(reached.map(|reached| reached.map(|_| Value::Null)));
        };
        let mids: Vec<&str> = reached.iter().map(String::as_str).collect();
        if !rides_by_call && !mids.is_empty() {
            return Ok(Some(Err(Differs::TailEdited)));
        }
        let rides = if mids.is_empty() {
            Default::default()
        } else {
            runner
                .rides_by_call(reference, &mids)
                .map_err(Unanswered::Rides)?
        };
        return Ok(Some(Ok(if rides.is_empty() {
            json!({ "tail": [] })
        } else {
            json!({ "tail": [], "rides": rides })
        })));
    };
    let tail = held.map(|held| tail(held, answer, Some(plan)));
    let mut answered = match tail {
        Some(Ok(items)) => serde_json::to_value(items).map(|items| json!({ "items": items })),
        _ => serde_json::to_value(plan),
    }
    .map_err(|_| Unanswered::Convert)?;
    runner
        .answer_planned_turn_notes(
            reference,
            answer,
            &plan.items,
            &mut answered["items"],
            model,
        )
        .map_err(Unanswered::TurnNotes)?;
    match tail {
        Some(Ok(_)) => Ok(Some(Ok(json!({ "tail": answered["items"].take() })))),
        Some(Err(differs)) => {
            answer["plan"] = answered;
            Ok(Some(Err(differs)))
        }
        None => {
            answer["plan"] = answered;
            Ok(None)
        }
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

    /// [`surface`] carrying `plan`, as a step's answer in full carries the plan it built.
    fn answering(plan: &HostPlan) -> Value {
        let mut surface = surface();
        surface["plan"] = serde_json::to_value(plan).unwrap();
        surface
    }

    /// Answers `held` in `surface` as the endpoint does: the appended items converted
    /// from the plan when [`tail`] finds them, and why not otherwise.
    fn answered(held: &Value, surface: &mut Value, plan: Option<&HostPlan>) {
        let items = tail(held, surface, plan)
            .map(|items| json!({"tail": serde_json::to_value(items).unwrap()}));
        answer(surface, items);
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

    /// Pi stores a reply that a person stopped before its first word, and lists it in the plan
    /// without a number. OpenCode 2's plan doesn't have it at all.
    #[test]
    fn a_request_that_would_append_a_stopped_reply_is_answered_in_full() {
        let pi = plan(vec![
            entry("a0", &[5]),
            entry("stopped", &[]),
            entry("c2", &[8, 9]),
        ]);
        let mut of_pi = held();
        of_pi["through"] = json!("a0");
        of_pi["tail"] = json!([{"mid": "c2", "tags": [8, 9]}]);
        assert!(tail(&of_pi, &surface(), Some(&pi)).is_ok());
        for (held, plan, before, new) in [
            (of_pi, &pi, "f9", "stopped"),
            (held(), &three(), "msg_0", "msg_ab"),
        ] {
            let mut surface = surface();
            surface["excluded_message_ids"] = json!([before]);
            assert!(tail(&held, &surface, Some(plan)).is_ok(), "{before}");
            surface["excluded_message_ids"] = json!([before, new]);
            let answered = tail(&held, &surface, Some(plan));
            assert_eq!(answered, Err(Differs::TailEdited), "{new}");
        }
        // Without a compaction plan the plugin lists the ids of what it appends.
        let mut surface = surface();
        surface["excluded_message_ids"] = json!(["msg_b"]);
        assert_eq!(unplanned(&held(), &surface), Err(Differs::TailEdited));
    }

    /// A plugin that holds the request through a message is answered the plan's items
    /// for the messages after it, and nothing it already holds.
    #[test]
    fn a_plugin_that_holds_the_request_is_answered_its_appended_items() {
        let plan = three();
        assert_eq!(tail(&held(), &surface(), Some(&plan)), Ok(&plan.items[1..]));
        let mut short = surface();
        short.as_object_mut().unwrap().remove("plan");
        answered(&held(), &mut short, Some(&plan));
        assert_eq!(
            short["held"],
            json!({"same": true, "tail": &plan.items[1..]})
        );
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

    /// Anything the plugin's kept request wasn't rendered under is answered in full, and
    /// says why. Short answers leave such an answer whole.
    #[test]
    fn a_plugin_that_holds_something_else_is_answered_in_full() {
        let plan = three();
        let differs = |held: Value, surface: Value, plan: Option<&HostPlan>| {
            let why = tail(&held, &surface, plan).unwrap_err();
            let mut answered_in_full = surface.clone();
            answered(&held, &mut answered_in_full, plan);
            assert_eq!(
                answered_in_full["held"],
                json!({"same": false, "why": why.code()})
            );
            assert_eq!(answered_in_full["system_text"], surface["system_text"]);
            assert_eq!(answered_in_full["plan"], surface["plan"]);
            why
        };
        let with = |member: &str, value: Value| {
            let mut held = held();
            held[member] = value;
            held
        };
        let offered_unplanned = {
            let mut offered = surface();
            offered["install"] = json!(true);
            offered
        };
        assert_eq!(
            differs(held(), offered_unplanned, None),
            Differs::PlanOffered
        );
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
        answered(&held, &mut surface, Some(&plan));
        assert_eq!(surface["held"]["same"], true, "{}", surface["held"]);
        // An entry with no numbered part the host stored after the module read.
        held["leaf"] = json!("msg_d");
        let mut surface = answering(&plan);
        answered(&held, &mut surface, Some(&plan));
        assert_eq!(
            surface["held"],
            json!({"same": false, "why": "leaf_unread"})
        );
        assert!(
            surface.get("plan").is_some(),
            "an answer in full keeps its plan"
        );
    }

    /// A session with no compaction plan renders no numbers and no view: its kept request
    /// still leads the next one under the same plan generation, unless the signed floor
    /// leaves out a part of a message the request appends. A send riding an appended
    /// message's tool result is answered short: the plugin gets it by its call (`rides`).
    #[test]
    fn a_session_with_no_plan_is_answered_short_unless_its_floor_reaches_an_appended_message() {
        let held = json!({"generation": 4, "view": null, "epoch": 0, "through": "msg_a",
            "tail": [{"mid": "msg_b", "tags": []}, {"mid": "msg_c", "tags": []}]});
        let unplanned = |rides: Value| {
            let mut surface = json!({"managed": true, "generation": 4,
                "system_text": "text", "tools": [{"name": "board"}]});
            if !rides.is_null() {
                surface["ride_plan"] = rides;
            }
            surface
        };
        assert_eq!(tail(&held, &unplanned(Value::Null), None), Ok(&[][..]));
        // A send riding the kept request's own messages was rendered with them.
        let earlier = json!({"items": [{"item": "entry", "mid": "msg_a", "parts": []}],
            "drop": {"msg_0": ["prt_1"]}});
        let mut short = unplanned(earlier.clone());
        answered(&held, &mut short, None);
        assert_eq!(short["held"], json!({"same": true, "tail": []}));
        for held_by_plugin in ["system_text", "tools", "plan", "ride_plan"] {
            assert!(short.get(held_by_plugin).is_none(), "{held_by_plugin}");
        }
        // A send riding an appended message reaches the plugin by its call.
        let riding = json!({"items": [{"item": "entry", "mid": "msg_c", "parts": []}]});
        assert_eq!(
            super::unplanned(&held, &unplanned(riding)),
            Ok(vec!["msg_c".to_owned()])
        );
        // A part left out of an appended message needs the rides-only plan.
        let reaching = json!({"items": [], "drop": {"msg_b": ["prt_2"]}});
        {
            let mut full = unplanned(reaching.clone());
            answered(&held, &mut full, None);
            assert_eq!(full["held"], json!({"same": false, "why": "tail_edited"}));
            assert_eq!(
                full["ride_plan"], reaching,
                "an answer in full keeps its rides"
            );
            assert_eq!(full["system_text"], "text");
        }
        let with = |member: &str, value: Value| {
            let mut held = held.clone();
            held[member] = value;
            held
        };
        let why = |held: Value| tail(&held, &unplanned(earlier.clone()), None).unwrap_err();
        assert_eq!(why(with("generation", json!(3))), Differs::PlanChanged);
        assert_eq!(why(with("generation", Value::Null)), Differs::PlanChanged);
        assert_eq!(
            why(with("through", Value::Null)),
            Differs::ThroughNotPlanned
        );
        assert_eq!(why(with("tail", Value::Null)), Differs::TailEdited);
        assert_eq!(
            why(with("tail", json!([{"tags": []}]))),
            Differs::TailEdited
        );
    }

    /// A run with structured output adds a tool its next run drops, under the same plan
    /// generation. A plugin that names the digest of its kept request's tools is answered
    /// in full when they aren't the surface's, numbered or not; one that names none is
    /// answered on the other rules alone.
    #[test]
    fn a_request_whose_tools_changed_is_answered_in_full() {
        let kept = json!([{"name": "board"}, {"name": "submit_result"}]);
        let now = json!([{"name": "board"}]);
        let unplanned = json!({"managed": true, "generation": 4, "system_text": "text",
            "tools": now});
        let mut unnumbered = json!({"generation": 4, "view": null, "epoch": 0, "through": "msg_a",
            "tail": [{"mid": "msg_b", "tags": []}]});
        assert_eq!(tail(&unnumbered, &unplanned, None), Ok(&[][..]));
        unnumbered["tools"] = json!(tools_digest(&kept));
        assert_eq!(
            tail(&unnumbered, &unplanned, None),
            Err(Differs::ToolsChanged)
        );
        unnumbered["tools"] = json!(tools_digest(&now));
        assert_eq!(tail(&unnumbered, &unplanned, None), Ok(&[][..]));

        let plan = three();
        let mut numbered = held();
        numbered["tools"] = json!(tools_digest(&kept));
        let mut surface = surface();
        surface["tools"] = now.clone();
        assert_eq!(
            tail(&numbered, &surface, Some(&plan)),
            Err(Differs::ToolsChanged)
        );
        numbered["tools"] = json!(tools_digest(&now));
        assert!(tail(&numbered, &surface, Some(&plan)).is_ok());

        let mut full = unplanned.clone();
        full["tools_digest"] = json!(tools_digest(&now));
        answered(&unnumbered, &mut full, None);
        assert_eq!(full["held"], json!({"same": true, "tail": []}));
        assert!(
            full.get("tools_digest").is_none(),
            "the plugin holds the digest"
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
