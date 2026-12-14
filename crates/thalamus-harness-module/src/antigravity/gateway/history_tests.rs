use super::*;

fn step(idx: i64, kind: &str, role: &str, parts: Value) -> Step {
    Step {
        idx,
        body: json!({"id": format!("step-{idx}"), "kind": kind, "role": role, "parts": parts}),
    }
}

/// The stored steps of a turn as the real 1.5.29 agent writes them: a prompt, a reply
/// with one call and its result, a reply with two parallel calls and their two results,
/// a signed final text, then a prompt with an image.
fn steps() -> Vec<Step> {
    vec![
        step(0, "prompt", "user", json!([{"text": "FIRST"}])),
        step(
            1,
            "model",
            "model",
            json!([{"functionCall": {"id": "c1", "name": "echo", "args": {"text": "a"}}, "thoughtSignature": "sig1"}]),
        ),
        step(
            2,
            "tool",
            "user",
            json!([{"functionResponse": {"id": "c1", "name": "echo", "response": {"output": "ECHO a"}}}]),
        ),
        step(
            3,
            "model",
            "model",
            json!([
                {"functionCall": {"id": "c2", "name": "echo", "args": {"text": "b"}}, "thoughtSignature": "sig2"},
                {"functionCall": {"id": "c3", "name": "manage_task", "args": {"Action": "list"}}}
            ]),
        ),
        step(
            4,
            "tool",
            "user",
            json!([{"functionResponse": {"id": "c2", "name": "echo", "response": {"output": "ECHO b"}}}]),
        ),
        step(
            5,
            "tool",
            "user",
            json!([{"functionResponse": {"id": "c3", "name": "manage_task", "response": {"error": "denied"}}}]),
        ),
        step(
            6,
            "model",
            "model",
            json!([{"text": "done", "thoughtSignature": "sig6"}]),
        ),
        step(
            7,
            "prompt",
            "user",
            json!([{"text": "SECOND"}, {"inlineData": {"mimeType": "image/png", "data": "AA=="}}]),
        ),
    ]
}

/// The planner request's `contents` for those steps, as the agent sends them: no call
/// ids, the prompt wrapped with metadata, results grouped per reply.
fn items() -> Vec<Value> {
    vec![
        json!({"role": "user", "parts": [{"text": "<USER_REQUEST>\nFIRST\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>"}]}),
        json!({"role": "model", "parts": [{"functionCall": {"name": "echo", "args": {"text": "a"}}, "thoughtSignature": "sig1"}]}),
        json!({"role": "user", "parts": [{"functionResponse": {"name": "echo", "response": {"output": "ECHO a"}}}]}),
        json!({"role": "model", "parts": [
            {"functionCall": {"name": "echo", "args": {"text": "b"}}, "thoughtSignature": "sig2"},
            {"functionCall": {"name": "manage_task", "args": {"Action": "list"}}}
        ]}),
        json!({"role": "user", "parts": [
            {"functionResponse": {"name": "echo", "response": {"output": "ECHO b"}}},
            {"functionResponse": {"name": "manage_task", "response": {"error": "denied"}}}
        ]}),
        json!({"role": "model", "parts": [{"text": "done", "thoughtSignature": "sig6"}]}),
        json!({"role": "user", "parts": [{"text": "<USER_REQUEST>\nSECOND\n</USER_REQUEST>"}, {"inlineData": {"mimeType": "image/png", "data": "AA=="}}]}),
    ]
}

fn entry(idx: i64, parts: &[Option<&str>]) -> Known {
    Known::Entry {
        idx,
        mid: format!("step-{idx}"),
        parts: parts.iter().map(|part| part.map(str::to_owned)).collect(),
    }
}

fn results(pairs: &[(i64, &str)]) -> Known {
    Known::Results {
        results: pairs
            .iter()
            .map(|(idx, call)| (format!("step-{idx}"), (*call).to_owned()))
            .collect(),
    }
}

fn plan(items: Value, drop: Value, through: Option<&str>) -> HostPlan {
    HostPlan {
        items: serde_json::from_value(items).unwrap(),
        drop: serde_json::from_value(drop).unwrap(),
        through: through.map(str::to_owned),
        last_tag: 0,
    }
}

#[test]
fn each_item_pairs_with_the_steps_behind_it() {
    let known = pair(&items(), &steps()).unwrap().unwrap().known;
    assert_eq!(
        known,
        vec![
            entry(0, &[Some("0")]),
            entry(1, &[Some("c1")]),
            results(&[(2, "c1")]),
            entry(3, &[Some("c2"), Some("c3")]),
            results(&[(4, "c2"), (5, "c3")]),
            entry(6, &[Some("0")]),
            entry(7, &[Some("0"), Some("1")]),
        ]
    );
}

#[test]
fn a_step_not_stored_yet_leaves_the_pairing_open() {
    let mut steps = steps();
    steps.pop();
    assert!(pair(&items(), &steps).unwrap().is_none());
}

#[test]
fn steps_the_agent_never_sends_are_passed_over() {
    let mut steps = steps();
    steps.insert(
        1,
        step(1, "checkpoint", "system", json!([{"text": "summary"}])),
    );
    for (at, step) in steps.iter_mut().enumerate() {
        step.idx = at as i64;
        step.body["id"] = json!(format!("step-{at}"));
    }
    let paired = pair(&items(), &steps).unwrap().unwrap();
    assert_eq!(paired.known[1], entry(2, &[Some("c1")]));
    assert_eq!(paired.unsent, ["step-1"]);
}

#[test]
fn an_item_that_isnt_its_step_is_refused() {
    let mut items = items();
    items[5]["parts"][0]["text"] = json!("something else");
    let why = pair(&items, &steps()).unwrap_err();
    assert!(why.contains("item 5"), "{why}");
    let mut items = self::items();
    items[3]["parts"][1]["functionCall"]["name"] = json!("echo");
    assert!(pair(&items, &steps()).is_err());
}

/// A view that cuts before the final reply: the summary takes the place of the steps
/// before it, the kept reply is numbered and keeps its signature, and the newer prompt
/// goes as the agent sent it.
#[test]
fn a_cut_renders_the_summary_the_kept_reply_and_newer_items() {
    let items = items();
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let plan = plan(
        json!([
            {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "tag": 10, "prefix": true}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let out = render(&items, &known, &HashSet::new(), &plan).unwrap();
    assert_eq!(
        out,
        vec![
            json!({"role": "user", "parts": [{"text": "SUMMARY"}]}),
            json!({"role": "model", "parts": [{"text": "§10§ done", "thoughtSignature": "sig6"}]}),
            items[6].clone(),
        ]
    );
}

/// A kept reply's calls keep their results right after it: a call's output edit, its
/// number and the sends riding it go on its result; a dropped first call leaves its
/// result out and puts Google's placeholder signature on the call that remains.
#[test]
fn results_follow_their_calls_edits_and_a_dropped_first_call() {
    let items = items();
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let plan = plan(
        json!([
            {"item": "entry", "ordinal": 4, "mid": "step-3", "parts": [
                {"id": "c3", "tag": 7, "prefix": true, "replace": [{"field": "output", "value": "short"}],
                 "rides": [{"index": 0, "sender": "aft", "text": "NUDGE", "text_bytes": 5}]}
            ]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({"step-3": ["c2"]}),
        Some("step-6"),
    );
    let out = render(&items, &known, &HashSet::new(), &plan).unwrap();
    assert_eq!(out.len(), 4, "{out:#?}");
    assert_eq!(
        out[0],
        json!({"role": "model", "parts": [{"functionCall": {"name": "manage_task", "args": {"Action": "list"}}, "thoughtSignature": "skip_thought_signature_validator"}]})
    );
    assert_eq!(
        out[1],
        json!({"role": "user", "parts": [{"functionResponse": {"name": "manage_task", "response": {"error": "§7§ short\n\nNUDGE"}}}]})
    );
    assert_eq!(out[2], items[5]);
    assert_eq!(out[3], items[6]);
}

#[test]
fn a_replaced_text_loses_its_signature_and_two_adjacent_replies_are_refused() {
    let items = items();
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let replaced = plan(
        json!([
            {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false, "replace": [{"field": "text", "value": "shorter"}]}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let out = render(&items, &known, &HashSet::new(), &replaced).unwrap();
    assert_eq!(
        out[1],
        json!({"role": "model", "parts": [{"text": "shorter"}]})
    );
    let adjacent = plan(
        json!([
            {"item": "entry", "ordinal": 2, "mid": "step-1", "parts": []},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({"step-1": ["c1"]}),
        Some("step-6"),
    );
    // step-1 keeps no part and is left out, so its neighbours are a reply and a prompt.
    assert!(render(&items, &known, &HashSet::new(), &adjacent).is_ok());
    let two_replies = plan(
        json!([
            {"item": "entry", "ordinal": 2, "mid": "step-1", "parts": [{"id": "c1", "prefix": false}]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    // step-1's results go right after it, so the two replies never touch.
    assert!(render(&items, &known, &HashSet::new(), &two_replies).is_ok());
}

#[test]
fn an_edit_the_render_cant_apply_names_its_entry_and_part() {
    let items = items();
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let plan = plan(
        json!([
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false, "replace": [{"field": "attachments", "value": []}, {"field": "colour", "value": "red"}]}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let failed = render(&items, &known, &HashSet::new(), &plan).unwrap_err();
    assert_eq!(failed.edit, Some(("step-6".to_owned(), "0".to_owned())));
}

/// A plan may name a step the agent never sends (a checkpoint or another system step): the
/// render leaves it out, and a plan naming a step the request should carry but doesn't is
/// refused.
#[test]
fn a_step_the_agent_never_sends_is_left_out_of_the_render() {
    let mut steps = steps();
    steps.insert(
        6,
        step(6, "other", "system", json!([{"text": "settings changed"}])),
    );
    for (at, step) in steps.iter_mut().enumerate() {
        step.idx = at as i64;
        step.body["id"] = json!(format!("step-{at}"));
    }
    let items = items();
    let paired = pair(&items, &steps).unwrap().unwrap();
    assert_eq!(paired.unsent, ["step-6"]);
    let unsent: HashSet<String> = paired.unsent.into_iter().collect();
    let plan = plan(
        json!([
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]},
            {"item": "entry", "ordinal": 8, "mid": "step-7", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({}),
        Some("step-7"),
    );
    let out = render(&items, &paired.known, &unsent, &plan).unwrap();
    assert_eq!(out, vec![items[5].clone(), items[6].clone()]);
    assert!(render(&items, &paired.known, &HashSet::new(), &plan).is_err());
}

/// A step stored after the request's last item (the reply the request asks for, stored as
/// it goes out) is left out even when the plan names it.
#[test]
fn a_step_stored_after_the_request_is_left_out() {
    let items = items();
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let plan = plan(
        json!([
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]},
            {"item": "entry", "ordinal": 8, "mid": "step-7", "parts": [{"id": "0", "prefix": false}]},
            {"item": "entry", "ordinal": 9, "mid": "step-8", "parts": []}
        ]),
        json!({}),
        Some("step-8"),
    );
    let out = render(&items, &known, &HashSet::new(), &plan).unwrap();
    assert_eq!(out, vec![items[5].clone(), items[6].clone()]);
}
