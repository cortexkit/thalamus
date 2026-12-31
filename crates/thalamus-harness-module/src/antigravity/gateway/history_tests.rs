use super::*;
use crate::neutral::views::RENDER_EPOCH as EPOCH;

#[test]
fn private_thought_is_not_the_answer_or_a_new_numbered_part() {
    let mut request = items();
    let private = json!({"text":"not an answer", "thought":true});
    request[5]["parts"]
        .as_array_mut()
        .unwrap()
        .insert(0, private);
    assert!(pair(&request, &steps()).is_err());
    omit_thinking(&mut request);
    assert_eq!(request, items());
    assert_eq!(
        pair(&request, &steps()).unwrap().unwrap().known[5],
        entry(6, &[Some("0")])
    );
    request[5]["parts"][0]["text"] = json!("changed answer");
    assert!(pair(&request, &steps()).is_err());
}

/// The render of a chat that didn't leave closed messages behind on its way here.
fn render(
    items: &[Value],
    known: &[Known],
    unsent: &HashSet<String>,
    plan: &HostPlan,
    epoch: u32,
    notes: &Notes,
) -> Result<Vec<Value>, Failed> {
    super::render(
        items,
        known,
        unsent,
        plan,
        epoch,
        notes,
        &StepNames::plain(),
    )
}

fn step(idx: i64, kind: &str, role: &str, parts: Value) -> Step {
    Step {
        pictures: Vec::new(),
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
        pictures: Vec::new(),
    }
}

fn results(pairs: &[(i64, &str)]) -> Known {
    Known::Results {
        last: pairs.last().unwrap().0,
        results: pairs
            .iter()
            .map(|(idx, call)| (format!("step-{idx}"), (*call).to_owned()))
            .collect(),
        pictures: pairs.iter().map(|(idx, _)| (*idx, Vec::new())).collect(),
    }
}

fn plan(items: Value, drop: Value, through: Option<&str>) -> HostPlan {
    HostPlan {
        items: serde_json::from_value(items).unwrap(),
        drop: serde_json::from_value(drop).unwrap(),
        through: through.map(str::to_owned),
        last_tag: 0,
        signs_above: None,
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

/// The agent stores a prompt whole and drops what shows nothing from its request.
#[test]
fn a_prompt_pairs_without_the_invisible_characters_the_agent_drops() {
    let mut steps = steps();
    steps[0].body["parts"][0]["text"] = json!("FI\u{200B}RST\u{E000}\u{1B}");
    let known = pair(&items(), &steps).unwrap().unwrap().known;
    assert_eq!(known[0], entry(0, &[Some("0")]));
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
    let out = render(&items, &known, &HashSet::new(), &plan, EPOCH, &Notes::new()).unwrap();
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
    let out = render(&items, &known, &HashSet::new(), &plan, EPOCH, &Notes::new()).unwrap();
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

/// A reply moved here from another harness holds a call Google never signed. Its first
/// call goes with Google's placeholder signature, and a signed call keeps its own.
#[test]
fn a_moved_reply_s_unsigned_first_call_takes_the_placeholder() {
    let mut steps = steps();
    steps[1].body["parts"][0]
        .as_object_mut()
        .unwrap()
        .remove("thoughtSignature");
    let mut items = items();
    items[1]["parts"][0]
        .as_object_mut()
        .unwrap()
        .remove("thoughtSignature");
    let known = pair(&items, &steps).unwrap().unwrap().known;
    let plan = plan(
        json!([
            {"item": "entry", "ordinal": 2, "mid": "step-1", "parts": [{"id": "c1", "prefix": false}]},
            {"item": "entry", "ordinal": 4, "mid": "step-3", "parts": [
                {"id": "c2", "prefix": false}, {"id": "c3", "prefix": false}
            ]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let out = render(&items, &known, &HashSet::new(), &plan, EPOCH, &Notes::new()).unwrap();
    assert_eq!(
        out[0],
        json!({"role": "model", "parts": [{"functionCall": {"name": "echo", "args": {"text": "a"}}, "thoughtSignature": "skip_thought_signature_validator"}]})
    );
    assert_eq!(out[2], items[3]);
}

#[test]
fn a_replaced_text_loses_its_signature_and_a_reply_without_parts_is_left_out() {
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
    let out = render(
        &items,
        &known,
        &HashSet::new(),
        &replaced,
        EPOCH,
        &Notes::new(),
    )
    .unwrap();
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
    assert!(render(
        &items,
        &known,
        &HashSet::new(),
        &adjacent,
        EPOCH,
        &Notes::new()
    )
    .is_ok());
    let two_replies = plan(
        json!([
            {"item": "entry", "ordinal": 2, "mid": "step-1", "parts": [{"id": "c1", "prefix": false}]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    // step-1's results go right after it, so the two replies never touch.
    assert!(render(
        &items,
        &known,
        &HashSet::new(),
        &two_replies,
        EPOCH,
        &Notes::new()
    )
    .is_ok());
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
    let failed = render(&items, &known, &HashSet::new(), &plan, EPOCH, &Notes::new()).unwrap_err();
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
    let out = render(&items, &paired.known, &unsent, &plan, EPOCH, &Notes::new()).unwrap();
    assert_eq!(out, vec![items[5].clone(), items[6].clone()]);
    assert!(render(
        &items,
        &paired.known,
        &HashSet::new(),
        &plan,
        EPOCH,
        &Notes::new()
    )
    .is_err());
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
    let out = render(&items, &known, &HashSet::new(), &plan, EPOCH, &Notes::new()).unwrap();
    assert_eq!(out, vec![items[5].clone(), items[6].clone()]);
}

/// The notice the resumed agent adds as the last item of its next request, as captured
/// from the pinned agent on the Linux rig (its time stamp shortened).
fn notice() -> Value {
    json!({"role": "user", "parts": [{"text": "The following is a <SYSTEM_MESSAGE> not actually sent by the user. It is provided by the system as important information to pay attention to.\n\n<SYSTEM_MESSAGE>\n[Message] timestamp=t sender=system priority=MESSAGE_PRIORITY_LOW content=[Notice] All your subagents and background tasks have been stopped due to server restart. If you want a subagent to continue working, it needs to be revived by sending it a new message. If resuming work, please check on status and restart as needed.\n</SYSTEM_MESSAGE>"}]})
}

/// After a resume the agent's request ends with its notice, which it stores as steps the
/// reader doesn't model. The notice takes no step and goes as the agent sent it, right
/// after the prompt it follows; every later request, which carries it again, pairs and
/// renders it the same way.
#[test]
fn the_resumed_agents_notice_takes_no_step_and_goes_as_sent() {
    let mut steps = steps();
    steps.push(step(8, "other", "system", json!([])));
    steps.push(step(9, "other", "system", json!([])));
    let mut items = items();
    items.push(notice());
    let paired = pair(&items, &steps)
        .unwrap()
        .expect("the notice left the pairing open");
    assert_eq!(paired.known[6], entry(7, &[Some("0"), Some("1")]));
    assert_eq!(paired.known[7], Known::Notice);
    let plan = plan(
        json!([
            {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "prefix": false}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let out = render(
        &items,
        &paired.known,
        &HashSet::new(),
        &plan,
        EPOCH,
        &Notes::new(),
    )
    .unwrap();
    assert_eq!(
        out,
        vec![
            json!({"role": "user", "parts": [{"text": "SUMMARY"}]}),
            items[5].clone(),
            items[6].clone(),
            notice(),
        ]
    );

    // The next request carries the notice again, then the reply to it.
    steps.push(step(10, "model", "model", json!([{"text": "resumed"}])));
    let mut later = items.clone();
    later.push(json!({"role": "model", "parts": [{"text": "resumed"}]}));
    let again = pair(&later, &steps).unwrap().unwrap();
    assert_eq!(again.known[..8], paired.known[..]);
    assert_eq!(again.known[8], entry(10, &[Some("0")]));
    let out = render(
        &later,
        &again.known,
        &HashSet::new(),
        &plan,
        EPOCH,
        &Notes::new(),
    )
    .unwrap();
    assert_eq!(out[3], notice());
    assert_eq!(out[4], later[8]);
}

/// A prompt a person sent that starts with the notice's words is the person's prompt: it
/// pairs with its own prompt step.
#[test]
fn a_prompt_that_starts_like_the_notice_still_takes_its_prompt_step() {
    let text = format!("{NOTICE_PREFIX}, typed by a person");
    let mut steps = steps();
    steps.push(step(8, "prompt", "user", json!([{"text": text}])));
    let mut items = items();
    items.push(json!({"role": "user", "parts": [{"text": text}]}));
    let known = pair(&items, &steps).unwrap().unwrap().known;
    assert_eq!(known[7], entry(8, &[Some("0")]));
}

#[test]
fn clipped_request_preserves_absolute_steps_and_the_visible_reply() {
    let rows = steps();
    let mut clipped = items()[3..].to_vec();
    clipped.insert(0, json!({"role":"user","parts":[{"text":"Continue"}]}));
    clipped.push(notice());
    assert!(pair(&clipped, &rows).is_err());
    let matched = tail::align(&clipped, &rows, 5).unwrap().unwrap();
    assert_eq!(matched.known[0], Known::Padding);
    assert_eq!(matched.known[1], entry(3, &[Some("c2"), Some("c3")]));
    assert_eq!(matched.known[2], results(&[(4, "c2"), (5, "c3")]));
    assert_eq!(matched.known[3], entry(6, &[Some("0")]));
    let view = plan(
        json!([
            {"item":"insert","id":"summary","role":"user","texts":["SUMMARY"]},
            {"item":"entry","ordinal":7,"mid":"step-6","parts":[{"id":"0","prefix":false}]}
        ]),
        json!({}),
        Some("step-6"),
    );
    let rendered = render(
        &clipped,
        &matched.known,
        &HashSet::new(),
        &view,
        EPOCH,
        &Notes::new(),
    )
    .unwrap();
    assert_eq!(rendered.len(), 4);
    assert_eq!(rendered[0]["parts"][0]["text"], "SUMMARY");
    assert_eq!(rendered[1..], clipped[3..]);
    assert!(tail::align(&clipped, &rows, 1).is_err());
    assert!(tail::align(&clipped[4..], &rows, 5).is_err());
    let original = tail::digest(&clipped);
    clipped[0]["parts"][0]["text"] = json!("Continue please");
    assert_ne!(original, tail::digest(&clipped));
    assert!(tail::align(&clipped, &rows, 5).is_err());
}

#[test]
fn a_real_continue_prompt_keeps_its_ordinal() {
    let mut rows = steps();
    rows[0].body["parts"][0]["text"] = json!("Continue");
    let mut request = items();
    request[0]["parts"][0]["text"] = json!("Continue");
    let matched = tail::align(&request, &rows, 0).unwrap().unwrap();
    assert_eq!(matched.known[0], entry(0, &[Some("0")]));
}

#[test]
fn a_reply_of_only_its_own_number_goes_out_as_the_model_wrote_it() {
    let part: PlanPart =
        serde_json::from_value(json!({"id": "0", "tag": 5, "prefix": true})).unwrap();
    let shown = |epoch| {
        rendered_part(
            json!({"text": "§5§"}),
            &part,
            true,
            Lowering {
                epoch,
                signs_above: None,
            },
            &mut HashSet::new(),
        )
        .unwrap()["text"]
            .clone()
    };
    assert_eq!(shown(EPOCH - 1), "§5§ ");
    assert_eq!(shown(EPOCH), "§5§");
}

/// A call that ended with its stopped turn has a step without a result. The agent answers
/// it in the next request, which pairs by the call the step names.
#[test]
fn a_stopped_calls_answer_pairs_with_its_step_without_a_result() {
    let stopped = |status: u64| {
        let mut tool = step(2, "tool", "user", json!([]));
        tool.body["status"] = json!(status);
        tool.body["toolCallId"] = json!("c1");
        tool.body["toolName"] = json!("echo");
        vec![
            step(0, "prompt", "user", json!([{"text": "FIRST"}])),
            step(
                1,
                "model",
                "model",
                json!([{"functionCall": {"id": "c1", "name": "echo", "args": {}}}]),
            ),
            tool,
        ]
    };
    let items = |name: &str| {
        vec![
            json!({"role": "user", "parts": [{"text": "FIRST"}]}),
            json!({"role": "model", "parts": [{"functionCall": {"name": "echo", "args": {}}}]}),
            json!({"role": "user", "parts": [{"functionResponse": {"name": name, "response": {"error": "stopped"}}}]}),
        ]
    };
    let paired = pair(&items("echo"), &stopped(6)).unwrap().unwrap();
    assert_eq!(
        paired.known[2],
        Known::Results {
            last: 2,
            results: vec![("step-2".into(), "c1".into())],
            pictures: vec![(2, Vec::new())],
        }
    );
    assert!(pair(&items("other"), &stopped(6)).is_err());
    // A step still running has no answer to pair.
    assert!(pair(&items("echo"), &stopped(2)).is_err());
}

/// The agent never sends a reply that was stopped half way, so such a step pairs with
/// nothing, wherever it stands. One whose call a tool step answers was sent.
#[test]
fn a_reply_stopped_half_way_takes_no_item() {
    let half = |idx: i64, status: u64| {
        let mut half = step(idx, "model", "model", json!([{"text": "hal"}]));
        half.body["status"] = json!(status);
        half
    };
    let next = step(3, "prompt", "user", json!([{"text": "SECOND"}]));
    let texts = |texts: &[&str]| -> Vec<Value> {
        texts
            .iter()
            .map(|text| json!({"role": "user", "parts": [{"text": text}]}))
            .collect()
    };
    let request = texts(&["FIRST", "SECOND"]);
    for status in [6, 7, 12] {
        let rows = [
            step(0, "prompt", "user", json!([{"text": "FIRST"}])),
            half(1, status),
            next.clone(),
        ];
        let paired = pair(&request, &rows).unwrap().unwrap();
        assert_eq!(
            paired.known,
            [entry(0, &[Some("0")]), entry(3, &[Some("0")])],
            "{status}"
        );
        assert_eq!(paired.unsent, ["step-1"]);
        let aligned = tail::align(&request, &rows, -1).unwrap().unwrap();
        assert_eq!(aligned.known, paired.known);
        // As the newest step it belongs to no request yet, or to none at all.
        let aligned = tail::align(&request[..1], &rows[..2], -1).unwrap();
        assert_eq!(aligned.unwrap().known, [entry(0, &[Some("0")])]);
    }
    assert!(pair(
        &request,
        &[
            step(0, "prompt", "user", json!([{"text": "FIRST"}])),
            half(1, 3),
            next
        ]
    )
    .is_err());

    let mut answered = steps();
    answered[1].body["status"] = json!(6);
    assert_eq!(
        pair(&items(), &answered).unwrap().unwrap().known,
        pair(&items(), &steps()).unwrap().unwrap().known
    );
}

/// A request that starts right after the cut is whole even when what a restart left behind
/// stands between them; the journal reader doesn't show those steps.
#[test]
fn a_cut_followed_by_what_a_restart_left_behind_still_lines_up() {
    let mut rows = steps();
    // Steps 4 to 6 of this chat are a trigger, its notice and a cut reply.
    let request = items()[6..].to_vec();
    rows.retain(|row| row.idx <= 3 || row.idx >= 7);
    let aligned = tail::align(&request, &rows, 3).unwrap().unwrap();
    assert_eq!(aligned.known[0], entry(7, &[Some("0"), Some("1")]));
    // A message between the cut and the request is one the agent left out.
    assert!(tail::align(&request, &rows, 2).is_err());
    // Without a step from before the cut, nothing says what the gap holds.
    assert!(tail::align(&request, &rows[4..], 3).is_err());
}

/// The agent's word that it threw a reply away, as 1.6.1 sends it.
fn discard_note() -> Value {
    json!({"role": "user", "parts": [{"text": "Error: A response attempt was discarded because its combined reasoning and output exceeded the output token limit\nPlease keep your reasoning and response shorter\nRetries remaining: 3"}]})
}

/// `steps()` with a reply the agent threw away, and its error step, before the final text.
fn steps_with_a_thrown_away_reply() -> Vec<Step> {
    let mut steps = steps();
    for (at, kind, status) in [(6, "model", 7), (7, "other", 3)] {
        let mut thrown = step(at, kind, "model", json!([{"text": "endless"}]));
        thrown.body["status"] = json!(status);
        steps.insert(at as usize, thrown);
    }
    for (at, step) in steps.iter_mut().enumerate() {
        step.idx = at as i64;
        step.body["id"] = json!(format!("step-{at}"));
    }
    steps
}

/// The request that asks again ends with the agent's note, and later ones carry the note and
/// the new reply. Neither names the reply that was thrown away, and a view that keeps it
/// leaves it out.
#[test]
fn a_reply_the_agent_threw_away_is_passed_over() {
    let steps = steps_with_a_thrown_away_reply();
    let mut again = items()[..5].to_vec();
    again.push(discard_note());
    for stored in [&steps[..8], &steps[..7]] {
        let known = tail::align(&again, stored, 0).unwrap().unwrap().known;
        assert_eq!(known[4], results(&[(4, "c2"), (5, "c3")]));
        assert_eq!(known[5], Known::Notice);
        assert_eq!(pair(&again, stored).unwrap().unwrap().known, known);
    }

    let mut later = items();
    later.insert(5, discard_note());
    let paired = tail::align(&later, &steps, 0).unwrap().unwrap();
    assert_eq!(paired.known[6], entry(8, &[Some("0")]));
    assert_eq!(paired.unsent, ["step-6", "step-7"]);
    let kept = plan(
        json!([
            {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "tag": 9, "prefix": true}]},
            {"item": "entry", "ordinal": 9, "mid": "step-8", "parts": [{"id": "0", "tag": 10, "prefix": true}]}
        ]),
        json!({}),
        Some("step-8"),
    );
    let unsent = paired.unsent.into_iter().collect();
    let out = render(&later, &paired.known, &unsent, &kept, EPOCH, &Notes::new()).unwrap();
    assert_eq!(out.len(), 3, "{out:#?}");
    assert_eq!(out[1]["parts"][0]["text"], "§10§ done");

    // A cut right before the thrown away reply leaves nothing of the chat out, and the view
    // that keeps the reply is served without it.
    let paired = tail::align(&later[6..], &steps, 5).unwrap().unwrap();
    let unsent = paired.unsent.into_iter().collect();
    let out = render(
        &later[6..],
        &paired.known,
        &unsent,
        &kept,
        EPOCH,
        &Notes::new(),
    )
    .unwrap();
    assert_eq!(out.len(), 3, "{out:#?}");
    assert_eq!(out[1]["parts"][0]["text"], "§10§ done");
    assert!(tail::align(&later[6..], &steps, 4).is_err());
}

/// The stream breaks off after the reply has asked for its tools, and the next try asks for the
/// same ones. The request carries only the reply whose tools ran.
#[test]
fn a_broken_off_reply_is_not_taken_for_the_one_that_asks_for_the_same_tools() {
    let mut steps = steps();
    let mut broken = steps[3].clone();
    broken.body["status"] = json!(7);
    let error = step(
        0,
        "other",
        "model",
        json!([{"text": "stream reading error"}]),
    );
    for _ in 0..2 {
        steps.splice(3..3, [broken.clone(), error.clone()]);
    }
    for (at, step) in steps.iter_mut().enumerate() {
        step.idx = at as i64;
        step.body["id"] = json!(format!("step-{at}"));
    }
    let whole = items();
    let mut told = items();
    told.insert(3, discard_note());
    for (request, at) in [(&whole, 3), (&told, 4)] {
        let paired = tail::align(request, &steps, -1).unwrap().unwrap();
        assert_eq!(paired.known[at].last_idx(), Some(7));
        assert_eq!(paired.known[at + 1], results(&[(8, "c2"), (9, "c3")]));
        assert_eq!(paired.known.len(), request.len());
        assert_eq!(
            paired.unsent[..4],
            ["step-3", "step-4", "step-5", "step-6"].map(str::to_owned)
        );
        assert_eq!(pair(request, &steps).unwrap().unwrap().known, paired.known);
    }
    // The newest reply isn't stored yet: the request waits for it.
    assert!(pair(&whole[..5], &steps[..7]).unwrap().is_none());
}

/// Google wants a reply to follow words of the user. A view that drops every call of a reply
/// and keeps its text leaves it next to the following reply, so both go as one.
#[test]
fn two_replies_a_view_leaves_next_to_each_other_go_as_one() {
    let mut steps = steps();
    steps[3].body["parts"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"text": "I look"}));
    let mut items = items();
    items[3]["parts"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"text": "I look"}));
    let known = pair(&items, &steps).unwrap().unwrap().known;
    let view = plan(
        json!([
            {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
            {"item": "entry", "ordinal": 4, "mid": "step-3", "parts": [{"id": "0", "tag": 7, "prefix": true}]},
            {"item": "entry", "ordinal": 7, "mid": "step-6", "parts": [{"id": "0", "tag": 10, "prefix": true}]}
        ]),
        json!({"step-3": ["c2", "c3"]}),
        Some("step-6"),
    );
    let out = render(&items, &known, &HashSet::new(), &view, EPOCH, &Notes::new()).unwrap();
    assert_eq!(
        out,
        vec![
            json!({"role": "user", "parts": [{"text": "SUMMARY"}]}),
            json!({"role": "model", "parts": [
                {"text": "§7§ I look"}, {"text": "§10§ done", "thoughtSignature": "sig6"}]}),
            items[6].clone(),
        ]
    );
}

/// The agent's request ends a result with the note that rode it. The plan carries the note
/// too, so it comes off first: it stands once, after the output and number the plan gives,
/// and goes when the view leaves it out. A result the plan doesn't touch stays as sent.
#[test]
fn a_note_the_agent_repeats_goes_out_once_or_as_the_view_says() {
    let mut items = items();
    let sent = "echo\n\nNUDGE";
    items[2]["parts"][0]["functionResponse"]["response"] = json!({"output": sent});
    let known = pair(&items, &steps()).unwrap().unwrap().known;
    let ride = json!([{"index": 0, "sender": "aft", "text": "NUDGE", "text_bytes": 5}]);
    let rendered = |part: Value, notes: &Notes| {
        let parts = if part.is_null() {
            json!([])
        } else {
            json!([part])
        };
        let plan = plan(
            json!([{"item": "entry", "ordinal": 2, "mid": "step-1", "parts": parts}]),
            json!({}),
            Some("step-6"),
        );
        let out = render(&items, &known, &HashSet::new(), &plan, EPOCH, notes).unwrap();
        out[1]["parts"][0]["functionResponse"]["response"]["output"].clone()
    };
    let notes = Notes::from([("step-1/c1".to_owned(), vec!["\n\nNUDGE".to_owned()])]);
    let numbered = json!({"id": "c1", "tag": 3, "prefix": true, "rides": ride});
    assert_eq!(rendered(numbered.clone(), &notes), "§3§ echo\n\nNUDGE");
    // It landed after the notes were read, and the plan has it.
    assert_eq!(rendered(numbered, &Notes::new()), "§3§ echo\n\nNUDGE");
    let shorter = json!({"id": "c1", "prefix": false, "rides": ride,
        "replace": [{"field": "output", "value": "short"}]});
    assert_eq!(rendered(shorter, &notes), "short\n\nNUDGE");
    assert_eq!(
        rendered(json!({"id": "c1", "prefix": false}), &notes),
        "echo"
    );
    assert_eq!(rendered(Value::Null, &notes), sent);
}

/// The chat was on Antigravity before, so its closed messages have the plain names of steps
/// with the same numbers. The plan names this conversation's own steps by its names.
#[test]
fn a_returned_chat_s_plan_names_the_steps_of_its_new_conversation() {
    let names = StepNames::after_border("a0d2ad85-1f3b-4c5d-8e9f-001122334455".parse().unwrap());
    let mut steps = steps();
    for step in &mut steps {
        step.body["id"] = json!(names.mid(step.idx));
    }
    let items = items();
    let known = pair(&items, &steps).unwrap().unwrap().known;
    let kept = |mid: &str, through: &str| {
        plan(
            json!([
                {"item": "insert", "id": "summary", "role": "user", "texts": ["SUMMARY"]},
                {"item": "entry", "ordinal": 27, "mid": mid, "parts": [{"id": "0", "tag": 10, "prefix": true}]}
            ]),
            json!({}),
            Some(through),
        )
    };
    let own = kept("step-a0d2ad85-6", "step-a0d2ad85-6");
    let out = super::render(
        &items,
        &known,
        &HashSet::new(),
        &own,
        EPOCH,
        &Notes::new(),
        &names,
    )
    .unwrap();
    assert_eq!(
        out,
        vec![
            json!({"role": "user", "parts": [{"text": "SUMMARY"}]}),
            json!({"role": "model", "parts": [{"text": "§10§ done", "thoughtSignature": "sig6"}]}),
            items[6].clone(),
        ]
    );
    // The closed `step-6` is another message, and this request doesn't carry it.
    for closed in [
        kept("step-6", "step-a0d2ad85-6"),
        kept("step-a0d2ad85-6", "step-6"),
    ] {
        assert!(super::render(
            &items,
            &known,
            &HashSet::new(),
            &closed,
            EPOCH,
            &Notes::new(),
            &names
        )
        .is_err());
    }
}

/// The agent wraps a picture without words as it does a text. The wrapper stands for no part of
/// the step, and goes with the picture when a view leaves that out.
#[test]
fn a_photo_without_words_pairs_with_its_step_and_takes_no_number() {
    let photo = json!({"inlineData": {"mimeType": "image/png", "data": "AA=="}});
    let wrapped = json!({"role": "user", "parts": [
        {"text": "<USER_REQUEST>\n\n</USER_REQUEST>"}, photo]});
    // A new picture is a file that the step names outside its body.
    let mut new = step(0, "prompt", "user", json!([]));
    new.pictures = vec![Mark {
        line: None,
        file: Some("file:///a.png".into()),
        sent: true,
    }];
    let moved = step(0, "prompt", "user", json!([photo]));
    for stored in [new, moved] {
        let paired = pair(std::slice::from_ref(&wrapped), &[stored])
            .unwrap()
            .unwrap();
        let Known::Entry { parts, .. } = &paired.known[0] else {
            panic!("{paired:?}");
        };
        assert_eq!(*parts, [None, Some("0".to_owned())]);
        let sent = |plan: &HostPlan| {
            let items = std::slice::from_ref(&wrapped);
            let unsent = HashSet::new();
            render(items, &paired.known, &unsent, plan, EPOCH, &Notes::new()).unwrap()
        };
        let keep = json!([{"item": "entry", "ordinal": 1, "mid": "step-0",
            "parts": [{"id": "0", "tag": 4, "prefix": true}]}]);
        let kept = plan(keep.clone(), json!({}), Some("step-0"));
        assert_eq!(sent(&kept), std::slice::from_ref(&wrapped));
        let dropped = plan(keep, json!({"step-0": ["0"]}), Some("step-0"));
        assert!(sent(&dropped).is_empty(), "an empty message goes out");
    }
    // A text the step doesn't hold is still an error where the step has no picture.
    let bare = step(0, "prompt", "user", json!([]));
    assert!(pair(std::slice::from_ref(&wrapped), &[bare]).is_err());
}
