use super::*;
use crate::compaction::{opencode, service::Lineage, source::FullSlice};
use thalamus_runner_core::compaction::{Edit, Plan};

fn text(mid: &str, body: &str) -> Value {
    json!({"info":{"id":mid,"role":"user"},"parts":[{"id":format!("{mid}-text"),"type":"text","text":body}]})
}

fn paint(message: &mut Value, part: usize, number: u64) {
    let prefix = cortexkit_role_llm_runner::tags::format_tag(number).unwrap();
    let part = &mut message["parts"][part];
    if part["type"] == "text" {
        part["text"] = json!(format!("{prefix} {}", part["text"].as_str().unwrap()));
    } else {
        part["state"]["output"] = json!(format!(
            "{prefix} {}",
            part["state"]["output"].as_str().unwrap()
        ));
    }
}

fn numbered(
    name: &str,
    checkpoint: u64,
    first: u64,
    raw: &[Value],
) -> Arc<thalamus_runner_core::computed::Numbering> {
    let h = compaction_tests::hosted();
    let compaction = h.compaction();
    compaction
        .tags()
        .lineage_checkpoint(name, checkpoint)
        .unwrap();
    let entries = raw
        .iter()
        .enumerate()
        .map(|(index, value)| (first + index as u64, value.clone()))
        .collect();
    let source = FullSlice::with_tag_rendered(entries, vec![true; raw.len()]);
    compaction
        .numbering(
            &Lineage {
                session_ref: name,
                lineage: name,
                source: &source,
                render_tags: true,
                model: None,
            },
            true,
        )
        .unwrap()
        .unwrap()
}

fn edits(raw: &[Value], first: u64, plan: Plan) -> Value {
    let entries: Vec<_> = raw
        .iter()
        .enumerate()
        .map(|(index, value)| (first + index as u64, value.clone()))
        .collect();
    let transcript = opencode::transcript(&entries, &vec![true; raw.len()]);
    json!(opencode::render(&plan, &transcript, None).unwrap())
}

fn replacement(from: u64, to: u64, body: &str) -> Plan {
    Plan {
        edits: vec![Edit::ReplaceRange {
            from,
            to,
            bytes: json!([{"info":{"role":"user"},"parts":[{"type":"text","text":body}]}])
                .to_string(),
        }]
        .into(),
    }
}

fn generated() -> Value {
    let mut cases = Vec::new();
    let raw = vec![text("u", "hello"), text("a", "answer")];
    let numbers = numbered("history-head", 0, 0, &raw);
    assert_eq!(numbers.number_of("u", "0"), Some(1));
    assert_eq!(numbers.number_of("a", "0"), Some(2));
    let view = edits(&raw, 0, replacement(0, 0, "memory"));
    let mut expected = vec![
        view[0]["messages"][0].clone(),
        raw[0].clone(),
        raw[1].clone(),
    ];
    paint(&mut expected[1], 0, numbers.number_of("u", "0").unwrap());
    paint(&mut expected[2], 0, numbers.number_of("a", "0").unwrap());
    cases.push(json!({"name":"history_head","first_ordinal":0,"checkpoint":0,"raw":raw,"edits":view,"expected":expected,"highest":numbers.highest()}));

    let raw = vec![
        text("u", "first"),
        text("a", "middle"),
        text("b", "later"),
        text("c", "last"),
    ];
    let numbers = numbered("middle-fold", 0, 0, &raw);
    assert_eq!(numbers.number_of("b", "0"), Some(3));
    assert_eq!(numbers.number_of("c", "0"), Some(4));
    let view = edits(&raw, 0, replacement(1, 2, "folded"));
    let mut expected = vec![
        raw[0].clone(),
        view[0]["messages"][0].clone(),
        raw[2].clone(),
        raw[3].clone(),
    ];
    paint(&mut expected[0], 0, numbers.number_of("u", "0").unwrap());
    paint(&mut expected[2], 0, numbers.number_of("b", "0").unwrap());
    paint(&mut expected[3], 0, numbers.number_of("c", "0").unwrap());
    cases.push(json!({"name":"middle_fold","first_ordinal":0,"checkpoint":0,"raw":raw,"edits":view,"expected":expected,"highest":numbers.highest()}));

    let raw = vec![
        text("u", "first"),
        json!({"info":{"id":"a","role":"assistant","time":{"completed":1}},"parts":[
        {"id":"reason","type":"reasoning","text":"signed thought","signature":"keep-exact"},
        {"id":"tool","type":"tool","tool":"read","callID":"call","state":{"status":"completed","input":{},"output":"large output"}},
        {"id":"after","type":"text","text":"after"}]}),
        text("b", "later"),
    ];
    let numbers = numbered("placeholder", 0, 0, &raw);
    assert_eq!(numbers.number_of("a", "0"), None);
    assert_eq!(numbers.number_of("a", "1"), Some(2));
    assert_eq!(numbers.number_of("a", "2"), Some(3));
    assert_eq!(numbers.number_of("b", "0"), Some(4));
    let placeholder = json!({"type":"text","text":"[dropped]"});
    let view = edits(
        &raw,
        0,
        Plan {
            edits: vec![Edit::ReplacePart {
                mid: "a".into(),
                part: "1".into(),
                bytes: placeholder.to_string(),
            }]
            .into(),
        },
    );
    let mut expected = raw.clone();
    expected[1]["parts"][1] = placeholder;
    paint(&mut expected[0], 0, numbers.number_of("u", "0").unwrap());
    paint(&mut expected[1], 1, numbers.number_of("a", "1").unwrap());
    paint(&mut expected[1], 2, numbers.number_of("a", "2").unwrap());
    paint(&mut expected[2], 0, numbers.number_of("b", "0").unwrap());
    cases.push(json!({"name":"dropped_placeholder","first_ordinal":0,"checkpoint":0,"raw":raw,"edits":view,"expected":expected,"highest":numbers.highest()}));

    let carrier = json!({"info":{"id":"carrier","role":"assistant","time":{"completed":1}},"parts":[
        {"id":"tool","type":"tool","tool":"read","callID":"call","state":{"status":"completed","input":{},"output":"result"}},
        {"id":"after","type":"text","text":"after result"}]});
    let reminder = json!({"info":{"id":"delivered","role":"user","thalamus_delivery":{"mode":"tool_result","call_key":"tool"}},"parts":[{"type":"text","text":"keep §77§ verbatim"}]});
    let stored = vec![text("u", "go"), carrier, text("later", "later"), reminder];
    let numbers = numbered("reminder-carrier", 0, 0, &stored);
    assert_eq!(numbers.number_of("carrier", "0"), Some(2));
    assert_eq!(numbers.number_of("delivered", "0"), Some(3));
    assert_eq!(numbers.number_of("carrier", "1"), Some(4));
    assert_eq!(numbers.number_of("later", "0"), Some(5));
    let raw = stored[..3].to_vec();
    let mut expected = raw.clone();
    paint(&mut expected[0], 0, numbers.number_of("u", "0").unwrap());
    paint(
        &mut expected[1],
        0,
        numbers.number_of("carrier", "0").unwrap(),
    );
    let output = expected[1]["parts"][0]["state"]["output"]
        .as_str()
        .unwrap()
        .to_owned();
    expected[1]["parts"][0]["state"]["output"] = json!(format!(
        "{output}\n\n§{}§ keep §77§ verbatim",
        numbers.number_of("delivered", "0").unwrap()
    ));
    paint(
        &mut expected[1],
        1,
        numbers.number_of("carrier", "1").unwrap(),
    );
    paint(
        &mut expected[2],
        0,
        numbers.number_of("later", "0").unwrap(),
    );
    cases.push(json!({"name":"reminder_carrier","first_ordinal":0,"checkpoint":0,"raw":raw,"edits":[],"landings":[{"id":"reminder","slot":"slot","text":"keep §77§ verbatim","fallback":false}],"expected":expected,"highest":numbers.highest()}));

    let empty: Vec<Value> = Vec::new();
    let numbers = numbered("empty-cut", 3, 2, &empty);
    assert_eq!(numbers.highest(), 3);
    let head = text("head", "memory");
    let view = json!([{"op":"replace","from":2,"to":2,"messages":[head]}]);
    let raw = vec![text("next", "next")];
    let next = numbered("empty-cut-next", 3, 2, &raw);
    assert_eq!(next.number_of("next", "0"), Some(4));
    let mut shown = raw[0].clone();
    paint(&mut shown, 0, next.number_of("next", "0").unwrap());
    cases.push(json!({"name":"empty_cut","first_ordinal":2,"checkpoint":3,"cut":{"mid":"marker","summary_mid":"summary","first_mid":"","digest":"a".repeat(64)},"edits":view,"phases":[{"raw":[],"expected":[head],"highest":3},{"raw":raw,"expected":[head,shown],"highest":next.highest()}]}));
    assert_eq!(
        cases
            .iter()
            .map(|case| case["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "history_head",
            "middle_fold",
            "dropped_placeholder",
            "reminder_carrier",
            "empty_cut"
        ]
    );
    json!({"authority":"thalamus-harness-module::compaction::service::Compaction::numbering","cases":cases})
}

#[test]
fn module_view_tag_vectors_are_current() {
    let actual = generated();
    if std::env::var_os("THALAMUS_PRINT_VIEW_TAG_VECTORS").is_some() {
        println!(
            "VIEW_TAG_VECTORS_BEGIN\n{}\nVIEW_TAG_VECTORS_END",
            serde_json::to_string_pretty(&actual).unwrap()
        );
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/opencode-view-tags.json");
    let expected: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(
        actual, expected,
        "the module's frozen numbering and view vectors changed"
    );
}
