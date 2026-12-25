use super::super::mapping;
use super::super::package::facts::told;
use super::super::sealed_list::Carried;
use super::*;
use cortexkit_role_llm_runner::message_marks::MessageMarks;
use serde_json::json;
use thalamus_harness_archive::{ClosedMessage, ResultPlace};

/// Message `ordinal` of a source, as the closed producer gives it.
fn message(ordinal: u64, role: &str, parts: Value, facts: Value) -> ClosedMessage {
    let entry = json!({"ordinal":ordinal,"mid":format!("m{ordinal}"),"role":role,"written_at":1,
        "digest":"d","parts":parts});
    ClosedMessage {
        entry: serde_json::from_value(entry).unwrap(),
        left_out: Default::default(),
        tag_base: Some(0),
        facts: facts.as_object().unwrap().clone(),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

fn text(id: &str) -> Value {
    json!({"id":id,"digest":"d","kind":"text","text":"words"})
}

fn call(id: &str, call: &str) -> Value {
    json!({"id":id,"digest":"d","kind":"tool","call_id":call,"name":"echo","input":"{}",
        "status":"completed","output":"done"})
}

fn sources(messages: &[ClosedMessage]) -> Sources {
    let source = |message: &ClosedMessage| Source {
        written_at: 100 * message.entry.ordinal,
        results_at: None,
        told: told(message).unwrap(),
    };
    messages
        .iter()
        .map(|message| (message.entry.ordinal, source(message)))
        .collect()
}

/// What a row took from message `ordinal`: which part became which.
fn share(ordinal: u64, parts: &[(&str, &str)]) -> Vec<Share> {
    vec![Share {
        source: mapping::Source {
            mid: format!("m{ordinal}"),
            ordinal: Some(ordinal),
        },
        parts: parts
            .iter()
            .map(|(from, to)| Carried::new(*from, *to))
            .collect(),
    }]
}

fn kept(
    harness: &str,
    rows: &[(Value, Vec<Share>)],
    sources: &Sources,
    sends: &BTreeMap<String, Vec<Delivery>>,
) -> Vec<(u64, Value)> {
    let (rows, shares): (Vec<Value>, Vec<Vec<Share>>) = rows.iter().cloned().unzip();
    let rows = Rows {
        harness,
        rows: &rows,
        shares: &shares,
    };
    of(&rows, sources, sends)
        .into_iter()
        .map(|message| {
            let facts = message.beside.map(|beside| json!(beside.facts));
            (message.written_at, facts.unwrap_or_default())
        })
        .collect()
}

fn reply(id: &str, blocks: Value) -> Value {
    json!({"id":id,"type":"message","role":"assistant",
        "message":{"role":"assistant","content":blocks}})
}

fn prompt(id: &str, words: &str) -> Value {
    json!({"id":id,"type":"user","text":words})
}

/// A reply that a harness can't store with several texts becomes several rows. Its run ends
/// once, on the last of them; everything that says who wrote it stays on each.
#[test]
fn only_the_last_piece_of_a_split_reply_ends_the_run() {
    let run = json!({"run_id":"run","episode":"1","final":true});
    let source = message(
        7,
        "assistant",
        json!([text("0"), text("1")]),
        json!({"run":run,"reply_method":"say","created_at":5,"completed_at":6,
            "part_orders":[{"part":"0","order":0},{"part":"1","order":2}]}),
    );
    let one = json!([{"type":"text","text":"words"}]);
    let rows = [
        (reply("a", one.clone()), share(7, &[("0", "0")])),
        (reply("b", one), share(7, &[("1", "0")])),
    ];
    let kept = kept(CLAUDE_CODE, &rows, &sources(&[source]), &BTreeMap::new());
    let ends: Vec<_> = kept.iter().map(|(_, f)| &f["run"]["final"]).collect();
    assert_eq!(ends, [false, true]);
    for (written_at, facts) in &kept {
        assert_eq!(*written_at, 700);
        assert_eq!(facts["run"]["run_id"], "run");
        assert_eq!(facts["reply_method"], "say");
        assert_eq!(facts["created_at"], 5);
    }
    let order = |order: u32| json!([{"part":"0","order":order}]);
    assert_eq!(kept[0].1["part_orders"], order(0));
    assert_eq!(kept[1].1["part_orders"], order(2));
}

/// The end of a run moves to the row that is now its last one: the message that stored the
/// results of its last calls has no row of its own on a harness that keeps them in the call.
#[test]
fn a_run_that_ended_with_a_result_ends_on_the_row_that_holds_it() {
    let run = |last: bool| json!({"run_id":"run","episode":"1","final":last});
    let asked = message(
        7,
        "assistant",
        json!([call("toolu", "toolu")]),
        json!({"run":run(false)}),
    );
    let mut answered = message(8, "user", json!([]), json!({"run":run(true)}));
    answered.results = vec![ResultPlace {
        call: 7,
        call_id: "toolu".into(),
        index: 0,
    }];
    let row = json!({"id":"a","type":"assistant","content":[
        {"type":"tool","id":"toolu","state":{"status":"completed"}}]});
    let mut shares = share(7, &[("toolu", "0")]);
    shares.extend(share(8, &[]));
    let facts = kept(
        OPENCODE2,
        &[(row, shares)],
        &sources(&[asked, answered]),
        &BTreeMap::new(),
    );
    assert_eq!(facts[0].1["run"]["final"], true);
}

/// A send names one message, so of the texts of a prompt only the first keeps its keys. Texts
/// that came from two senders each keep their own.
#[test]
fn only_the_first_piece_of_a_split_prompt_keeps_the_sends_keys() {
    let source = message(
        7,
        "user",
        json!([text("0"), text("1")]),
        json!({"sender":"prefrontal-core","send_id":"sent","client_message_id":"typed",
            "delivered_as":{"mode":"idle_start"},"created_at":5}),
    );
    let rows = [
        (prompt("a", "words"), share(7, &[("0", "text")])),
        (prompt("b", "words"), share(7, &[("1", "text")])),
    ];
    let sources = sources(&[source]);
    let send = |sender: &str, id: &str, notice: bool| {
        let mut marks = MessageMarks::default();
        marks.notice = notice;
        vec![Delivery {
            sender: Some(sender.into()),
            send_id: Some(id.into()),
            client_message_id: Some("typed".into()),
            marks,
            text_sha256: None,
            delivered_as: None,
            template: None,
            notice_maps: true,
            changed_by: Vec::new(),
        }]
    };
    let two = BTreeMap::from([
        ("a".to_owned(), send("prefrontal-core", "sent", false)),
        ("b".to_owned(), send("report-module", "report", true)),
    ]);
    for (sends, second) in [(BTreeMap::new(), "prefrontal-core"), (two, "report-module")] {
        let kept = kept(OPENCODE2, &rows, &sources, &sends);
        let [(_, first), (_, further)] = &kept[..] else {
            panic!("{kept:?}")
        };
        assert_eq!(first["send_id"], "sent");
        assert_eq!(first["client_message_id"], "typed");
        assert_eq!(first["sender"], "prefrontal-core");
        for key in ["send_id", "client_message_id"] {
            assert_eq!(further.get(key), None, "{key}: {further}");
        }
        assert_eq!(further["sender"], second);
        assert_eq!(
            further["notice"] == true,
            second == "report-module",
            "{further}"
        );
        for facts in [first, further] {
            assert_eq!(facts["delivered_as"]["mode"], "idle_start");
            assert_eq!(facts["created_at"], 5);
        }
    }
}

/// Who changed a message goes with it. Of the texts of one message that came from two sends, only
/// the one that was changed keeps the name. Where that isn't known, each says it.
#[test]
fn a_piece_of_a_split_prompt_names_who_changed_its_own_words() {
    let source = message(
        7,
        "user",
        json!([text("0"), text("1")]),
        json!({"sender":"prefrontal-core","changed_by":["hide"],"created_at":5}),
    );
    let rows = [prompt("a", "words"), prompt("b", "words")];
    let shares = [share(7, &[("0", "text")]), share(7, &[("1", "text")])];
    let rows = Rows {
        harness: OPENCODE2,
        rows: &rows,
        shares: &shares,
    };
    let send = |changed_by: &[&str]| {
        vec![Delivery {
            sender: Some("prefrontal-core".into()),
            send_id: None,
            client_message_id: None,
            marks: MessageMarks::default(),
            text_sha256: None,
            delivered_as: None,
            template: None,
            notice_maps: false,
            changed_by: changed_by.iter().map(|by| (*by).to_owned()).collect(),
        }]
    };
    let two = |b: &[&str]| BTreeMap::from([("a".to_owned(), send(&[])), ("b".to_owned(), send(b))]);
    let sources = sources(&[source]);
    for (sends, expected) in [
        (two(&["hide"]), [&[][..], &["hide"]]),
        (two(&[]), [&["hide"], &["hide"]]),
        (BTreeMap::new(), [&["hide"], &["hide"]]),
    ] {
        for (message, expected) in of(&rows, &sources, &sends).into_iter().zip(expected) {
            let beside = message.beside.unwrap();
            assert_eq!(beside.changed_by, expected, "{}", message.mid);
            // A build from before the member still decodes the facts, which it takes whole.
            assert!(beside.facts.changed_by.is_empty());
        }
    }
}

/// OpenCode stores a result inside its call, the others in a message of its own. A notice goes
/// with the result, and what stands after an answered call keeps its own part.
#[test]
fn facts_follow_the_results_out_of_a_call_and_back_into_it() {
    let notice = |part: u64| {
        json!({"part":part,"call_key":"m7/again","send_id":"note","sender":"module","text":"note",
            "delivered_as":"tool_result"})
    };
    let times = json!([{"tool_call_id":"first","call_key":"m7/first","started_at":3},
        {"tool_call_id":"again","call_key":"m7/again","schema_pin":"pin","started_at":4}]);
    let mut inline = message(
        7,
        "assistant",
        json!([text("0"), call("1", "first"), call("2", "again"), text("3")]),
        json!({"tool_times":times,"notices":[notice(2)],
            "reasoning_summaries":[{"part":3,"text":"short"}],
            "part_orders":(0..4).map(|at| json!({"part":at.to_string(),"order":at}))
                .collect::<Vec<_>>()}),
    );
    inline.results_inline = true;
    let used = |id: &str| json!({"type":"tool_use","id":id});
    let result = |id: &str| json!({"type":"tool_result","tool_use_id":id});
    let words = json!({"type":"text","text":"words"});
    let user = |id: &str, blocks: Value| {
        json!({"id":id,"type":"message","role":"user",
            "message":{"role":"user","content":blocks}})
    };
    let apart = [
        (
            reply("a", json!([words, used("first"), used("again"), words])),
            share(7, &[("0", "0"), ("1", "first"), ("2", "again"), ("3", "3")]),
        ),
        (
            user("b", json!([result("first"), result("again")])),
            share(7, &[]),
        ),
    ];
    let there = kept(CLAUDE_CODE, &apart, &sources(&[inline]), &BTreeMap::new());
    let (reply, results) = (&there[0].1, &there[1].1);
    assert_eq!(reply["reasoning_summaries"][0]["part"], 3);
    assert_eq!(reply.get("notices"), None, "it isn't on the call");
    assert_eq!(results["notices"][0]["part"], 1);
    assert_eq!(results["notices"][0]["call_key"], "m7/again");
    let parts: Vec<_> = reply["part_orders"].as_array().unwrap().iter().collect();
    assert_eq!(parts[2]["part"], "2");
    assert_eq!(reply["tool_times"][1]["call_key"], "m7/again");
    assert_eq!(reply["tool_times"][1]["schema_pin"], "pin");
    assert_eq!(reply["tool_times"][1]["call_carrier"], "thalamus-harness");
    assert_eq!(results.get("tool_times"), None);

    // Back again, the notice names the call that holds the result.
    let mut facts = reply.clone();
    facts["written_at"] = json!(1);
    let asked = message(
        17,
        "assistant",
        json!([
            text("0"),
            call("first", "first"),
            call("again", "again"),
            text("3")
        ]),
        facts,
    );
    let mut answered = message(18, "user", json!([]), results.clone());
    answered.results = ["first", "again"]
        .iter()
        .enumerate()
        .map(|(index, id)| ResultPlace {
            call: 17,
            call_id: (*id).into(),
            index,
        })
        .collect();
    let tool = |id: &str| json!({"type":"tool","id":id,"state":{"status":"completed"}});
    // The first text wasn't carried, so every part stands one place earlier.
    let row = json!({"id":"c","type":"assistant","content":[tool("first"), tool("again"), words]});
    let mut shares = share(17, &[("first", "0"), ("again", "1"), ("3", "2")]);
    shares.extend(share(18, &[]));
    let back = kept(
        OPENCODE2,
        &[(row, shares)],
        &sources(&[asked, answered]),
        &BTreeMap::new(),
    );
    let back = &back[0].1;
    assert_eq!(back["notices"][0]["part"], 1);
    assert_eq!(back["reasoning_summaries"][0]["part"], 2);
    let orders: Vec<_> = back["part_orders"].as_array().unwrap().iter().collect();
    assert_eq!(orders.len(), 3, "the part that wasn't carried has none");
    assert_eq!(*orders[2], json!({"part":"2","order":3}));
    assert_eq!(back["tool_calls"][1]["call_key"], "m7/again");
}

/// OpenCode names the parts of a user message by kind, and the facts count them: the frame
/// around a person's words, and the name of the photo after them.
#[test]
fn a_frame_and_a_photos_name_keep_their_parts_on_both_harnesses() {
    use cortexkit_role_llm_runner::attribution::host_frames::{
        CLAUDE_CODE_MID_TURN as CODE, CLAUDE_CODE_MID_TURN_HEAD as HEAD,
        CLAUDE_CODE_MID_TURN_TAIL as TAIL,
    };
    let words = format!("{HEAD}Look here.{TAIL}");
    let frame = json!({"part":0,"code":CODE,"head_bytes":HEAD.len(),"tail_bytes":TAIL.len()});
    let edges = ["head", "tail"]
        .map(|edge| json!({"part":format!("0#host_frame:{edge}"),"host_code":CODE}));
    let photo = |id: &str| {
        json!({"id":id,"digest":"d","kind":"file","mime":"image/png","name":"photo.png",
            "transport":"inline"})
    };
    let framed = |id: &str| json!({"id":id,"digest":"d","kind":"text","text":words});
    let facts = json!({"host_frames":[frame],"host_parts":edges});
    let picture = json!({"type":"image","source":{"type":"base64","data":""}});
    let cases = [
        (
            message(7, "user", json!([framed("0"), photo("1")]), facts.clone()),
            OPENCODE2,
            json!({"id":"a","type":"user","text":words,"files":[{"mime":"image/png"}]}),
            [("0", "text"), ("1", "file:0")],
        ),
        (
            message(7, "user", json!([framed("text"), photo("file:0")]), facts),
            CLAUDE_CODE,
            json!({"id":"a","type":"message","role":"user","message":{"role":"user",
                "content":[{"type":"text","text":words}, picture]}}),
            [("text", "0"), ("file:0", "1")],
        ),
    ];
    for (source, harness, row, parts) in cases {
        let rows = [(row, share(7, &parts))];
        let facts = &kept(harness, &rows, &sources(&[source]), &BTreeMap::new())[0].1;
        assert_eq!(facts["host_frames"], json!([frame]), "{harness}");
        assert_eq!(
            facts["file_names"],
            json!([{"part":1,"name":"photo.png"}]),
            "{harness}"
        );
        assert_eq!(facts.get("host_parts"), None, "they follow from the frame");
    }
}

/// What the move writes on its own, such as the result of an interrupted call, has no facts and
/// stands in the time of the message before it.
#[test]
fn a_row_without_a_source_has_a_time_and_no_facts() {
    let first = message(7, "user", json!([text("0")]), json!({"sender":"module"}));
    let rows = [
        (prompt("a", "words"), share(7, &[("0", "text")])),
        (prompt("b", "words"), Vec::new()),
    ];
    let kept = kept(OPENCODE2, &rows, &sources(&[first]), &BTreeMap::new());
    assert_eq!(kept[0].1["sender"], "module");
    assert_eq!(kept[1], (700, Value::Null));
}
