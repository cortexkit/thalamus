//! Pi's session file as a move writes it: what Pi loads from it, what the module's own reader
//! gives back, and what stays out of it.
use super::list::{apply_at_source, origins, rich_source};
use super::*;
use crate::runner::harness_move::pi;

/// Move `rig` after `border` to a chat that goes on with `provider`'s `model`.
async fn moved_to_model(rig: &Rig, border: &Border, provider: &str, model: &str) -> Vec<Value> {
    let model = move_in::Model {
        provider: provider.into(),
        model: model.into(),
    };
    runs_in_a_real_folder(rig);
    let (_, bytes, _) = rig
        .runner
        .test_translate(
            &rig.key,
            Direction::ToPi,
            &model,
            Some(border),
            hosts(),
            |_| {},
        )
        .await
        .unwrap();
    pi_rows(&bytes)
}

fn lines(bytes: &[u8]) -> Vec<Value> {
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(
        text.ends_with('\n'),
        "Pi adds its own lines behind the last"
    );
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// The ids of the messages Pi 1.11 loads: `buildSessionPath` and `buildContextEntries` of its
/// `session-manager.js`, step by step.
fn loaded_by_pi(lines: &[Value]) -> Vec<String> {
    let entries = &lines[1..];
    let by_id: BTreeMap<&str, &Value> = entries
        .iter()
        .map(|entry| (entry["id"].as_str().unwrap(), entry))
        .collect();
    let mut path = Vec::new();
    let mut current = entries.last();
    while let Some(entry) = current {
        path.push(entry);
        current = entry["parentId"].as_str().map(|parent| by_id[parent]);
    }
    path.reverse();
    let marker = path.iter().rposition(|entry| entry["type"] == "compaction");
    let kept: Vec<&&Value> = match marker {
        None => path.iter().collect(),
        Some(marker) => path[..marker]
            .iter()
            .skip_while(|entry| entry["id"] != path[marker]["firstKeptEntryId"])
            .chain(&path[marker + 1..])
            .collect(),
    };
    kept.into_iter()
        .map(|entry| entry["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_move_to_pi_names_where_every_part_came_from() {
    let expected = [
        json!([
            [
                "user",
                ["0", "1"],
                [[1, [["text", ["0"]], ["file:0", ["1"]]]]]
            ],
            ["user", ["0"], [[2, [["text", ["0"]]]]]],
            [
                "assistant",
                ["0", "1", "call_pictures", "call_words"],
                [[
                    3,
                    [
                        ["0", ["0"]],
                        ["1", ["1"]],
                        ["2", ["call_pictures"]],
                        ["3", ["call_words"]]
                    ]
                ]]
            ],
            // Pi keeps each result as a message without parts of its own.
            ["user", [], [[3, []]]],
            ["user", [], [[3, []], [4, [["text", []]]]]],
            ["user", ["0"], [[5, [["text", ["0"]]]]]],
            ["assistant", ["0", "1"], [[6, [["0", ["0"]], ["1", ["1"]]]]]],
        ]),
        json!([
            [
                "user",
                ["0", "1", "2"],
                [[1, [["0", ["0"]], ["1", ["1"]], ["2", ["2"]]]]]
            ],
            [
                "assistant",
                ["0", "1", "call_pictures", "call_words"],
                [[
                    2,
                    [
                        ["0", ["0"]],
                        ["1", ["1"]],
                        ["call_pictures", ["call_pictures"]],
                        ["call_words", ["call_words"]]
                    ]
                ]]
            ],
            ["user", [], [[3, []]]],
            ["user", [], [[3, []]]],
            ["user", ["0"], [[3, [["2", ["0"]]]]]],
            ["assistant", ["0", "1"], [[4, [["0", ["0"]], ["1", ["1"]]]]]],
        ]),
    ];
    for ((shape, direction), expected) in HOSTED[..2].iter().zip(expected) {
        let (rig, border) = rich_source(*shape).await;
        let output = moved(&rig, *direction, Some(&border)).await.unwrap();
        let rows = origins(output.sealed.as_ref().unwrap());
        for (at, row) in expected.as_array().unwrap().iter().enumerate() {
            assert_eq!(&rows[at], row, "{shape:?}, row {at}: {rows:#?}");
        }
    }
}

#[tokio::test]
async fn pi_loads_exactly_the_messages_after_the_cut() {
    let mut without_marker = 0;
    // The border before the turn, and right before its calls.
    for (shape, further) in [
        (Shape::Opencode2, 0),
        (Shape::Opencode2, 2),
        (Shape::ClaudeCode, 0),
        (Shape::ClaudeCode, 1),
    ] {
        let (rig, border) = rich_source(shape).await;
        let border = self::border(&rig, border.ordinal + further);
        let used = numbers(&rig).last().unwrap().0 - border.ordinal;
        for cut in 1..used {
            let case = format!("{shape:?}, border {further} on, a view that cuts {cut} after it");
            let through = crate::runner::compaction::rig::mid((border.ordinal + cut) as usize - 1);
            apply_at_source(&rig, &through);
            let output = moved(&rig, Direction::ToPi, Some(&border)).await.unwrap();
            let list = output.sealed.as_ref().unwrap();
            let lines = lines(&output.bytes);

            let header = &lines[0];
            assert_eq!(header["type"], "session", "{case}");
            assert_eq!(header["version"], 3, "{case}");
            let session = rig.runner.session(&rig.key).unwrap().unwrap();
            assert_eq!(header["cwd"], session.project_root, "{case}");
            // Every entry names the one before it, the marker included.
            let mut before = Value::Null;
            for entry in &lines[1..] {
                assert_eq!(entry["parentId"], before, "{case}: {entry}");
                before = entry["id"].clone();
            }
            // Pi's extension compares the times of an entry and its parent as text.
            let times: Vec<&str> = lines
                .iter()
                .skip(1)
                .map(|entry| entry["timestamp"].as_str().unwrap())
                .collect();
            assert!(times.is_sorted(), "{case}: {times:?}");
            assert!(times.iter().all(|at| at.len() == 24), "{case}: {times:?}");

            // What the source's view covers, as the list says it for each row.
            let covered = list
                .messages
                .iter()
                .position(|row| {
                    let sources = row.source.iter().flatten();
                    sources
                        .into_iter()
                        .any(|source| source.ordinal > border.ordinal + cut)
                })
                .unwrap();
            let splits = |at: usize| {
                // A result doesn't stand apart from its call.
                let row = &output.rows[at]["message"];
                row["role"] == "toolResult"
            };
            let from = (0..=covered)
                .rev()
                .find(|at| *at == 0 || !splits(*at))
                .unwrap();
            let after: Vec<String> = list.messages[from..]
                .iter()
                .map(|row| row.entry.mid.clone())
                .collect();
            assert_eq!(loaded_by_pi(&lines), after, "{case}");

            let markers: Vec<&Value> = lines
                .iter()
                .filter(|entry| entry["type"] == "compaction")
                .collect();
            let settled = output.finished.after_border.as_ref().unwrap();
            assert_eq!(markers.len(), usize::from(from > 0), "{case}");
            assert_eq!(settled.marker.is_some(), from > 0, "{case}");
            without_marker += usize::from(from == 0);
            if let Some(marker) = markers.first() {
                let id = settled.marker.as_ref().unwrap();
                assert_eq!(marker["details"][pi::MARKER_DETAIL], json!(id), "{case}");
                assert_eq!(
                    marker["details"]["cortexkit_checkpoint"],
                    json!({"checkpoint": settled.checkpoint,
                        "through": list.messages[from - 1].entry.mid,
                        "session": header["id"]}),
                    "{case}"
                );
                assert_eq!(marker["tokensBefore"], 0, "{case}");
                assert_eq!(marker["fromHook"], true, "{case}");
            }
        }
    }
    assert!(without_marker > 0, "no cut left everything in use");
}

/// Signed reasoning of an Anthropic model goes to an Anthropic model, with its signature.
/// Anywhere else it stays out: neither its words nor the signature are in the file.
#[tokio::test]
async fn reasoning_goes_only_to_the_provider_that_signed_it() {
    let words = "Two calls will do.";
    for shape in [Shape::Opencode2, Shape::ClaudeCode] {
        let (rig, border) = rich_source(shape).await;
        for (provider, model, carried) in [
            ("anthropic", "claude-haiku-5-5", true),
            ("openai", "gpt-5.5", false),
        ] {
            let rows = moved_to_model(&rig, &border, provider, model).await;
            let reply = rows
                .iter()
                .find(|row| row["message"]["role"] == "assistant")
                .unwrap();
            let thinking: Vec<&Value> = reply["message"]["content"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|block| block["type"] == "thinking")
                .collect();
            let expected = json!({"type":"thinking","thinking":words,
                "thinkingSignature":"signed-by-the-model"});
            let expected: Vec<&Value> = carried.then_some(&expected).into_iter().collect();
            assert_eq!(thinking, expected, "{shape:?} to {provider}");
            let said = json!(rows).to_string().matches(words).count();
            assert_eq!(said, usize::from(carried), "{shape:?} to {provider}");
            // The reply names the model that signed it, never the one the chat goes on with:
            // Pi sends reasoning only to the model its reply names.
            assert_eq!(reply["message"]["provider"], "anthropic");
            assert_eq!(reply["message"]["model"], "claude-opus-5");
            assert_eq!(reply["message"]["api"], "anthropic-messages");
        }
    }
}

/// A chat whose messages after the border are `used`, given as (role, content) in Anthropic's
/// form, with an answer behind them.
async fn claude_chat(used: Vec<(&str, Value)>) -> (Rig, Border) {
    let shape = Shape::ClaudeCode;
    let turn = per_turn(shape);
    let mut rows = chat(shape, 2);
    let count = used.len();
    for (n, (role, content)) in used.into_iter().enumerate() {
        let mut row = json!({"id":crate::runner::compaction::rig::mid(rows.len()),
            "type":"message","role":role,"message":{"role":role,"content":content},
            "time":{"created":5_000 + n}});
        if role == "assistant" {
            row["model"] = json!("claude-opus-5");
        }
        rows.push(row);
    }
    rows.push(answer(shape, rows.len(), 6_000));
    let rig = source_of(shape, rows, count).await;
    let border = border(&rig, 2 * turn as u64);
    (rig, border)
}

fn bodies(rows: &[Value]) -> Vec<Value> {
    rows.iter()
        .map(|row| {
            let mut message = row["message"].clone();
            let object = message.as_object_mut().unwrap();
            for member in ["usage", "timestamp", "api", "provider", "model"] {
                object.remove(member);
            }
            message
        })
        .collect()
}

#[tokio::test]
async fn calls_and_results_stand_in_pi_as_the_source_had_them() {
    let call = |id: &str, path: &str| json!({"type":"tool_use","id":id,"name":"mcp__thalamus__read","input":{"path":path}});
    let result =
        |id: &str, content: Value| json!({"type":"tool_result","tool_use_id":id,"content":content});
    let picture =
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}});
    let mut failed = result(
        "again",
        json!([{"type":"text","text":"No such file."}, picture]),
    );
    failed["is_error"] = json!(true);
    let used = vec![
        ("user", json!("Read both.")),
        ("assistant", json!([call("again", "a"), call("other", "b")])),
        // The second call was answered first.
        (
            "user",
            json!([
                result("other", json!("b's words")),
                result("again", json!("a's words"))
            ]),
        ),
        // The model uses the first id again, and this call fails.
        (
            "assistant",
            json!([{"type":"text","text":"Once more."}, call("again", "c")]),
        ),
        ("user", json!([failed])),
        // Nobody answered this call before the person went on.
        ("assistant", json!([call("lost", "d")])),
        ("user", json!("Stop that.")),
        ("user", json!("And tell me why.")),
    ];
    let (rig, border) = claude_chat(used).await;
    let output = moved(&rig, Direction::ToPi, Some(&border)).await.unwrap();
    let tool = |id: &str, path: &str| json!({"type":"toolCall","id":id,"name":"read","arguments":{"path":path}});
    let text = |words: &str| json!({"type":"text","text":words});
    let answered = |id: &str, content: Value, error: bool| json!({"role":"toolResult","toolCallId":id,"toolName":"read","content":content,"isError":error});
    let reply = |content: Value, stop: &str| json!({"role":"assistant","content":content,"stopReason":stop});
    let expected = [
        json!({"role":"user","content":[text("Read both.")]}),
        reply(json!([tool("again", "a"), tool("other", "b")]), "toolUse"),
        answered("other", json!([text("b's words")]), false),
        answered("again", json!([text("a's words")]), false),
        reply(json!([text("Once more."), tool("again", "c")]), "toolUse"),
        answered(
            "again",
            json!([text("No such file."), {"type":"image","mimeType":"image/png","data":PNG}]),
            true,
        ),
        reply(json!([tool("lost", "d")]), "toolUse"),
        json!({"role":"user","content":[text("Stop that.")]}),
        json!({"role":"user","content":[text("And tell me why.")]}),
    ];
    let written = bodies(&output.rows);
    for (at, message) in expected.iter().enumerate() {
        assert_eq!(&written[at], message, "message {at}");
    }
    // The provider reads what became of each call from the same rows.
    let first = border.ordinal + 1;
    let entries = mapped(Direction::ToPi, &output.rows, first, border.tag_checkpoint);
    let calls: Vec<Value> = entries
        .iter()
        .flat_map(|entry| &entry.parts)
        .filter_map(|part| match &part.body {
            cortexkit_role_compaction::part::PartBody::Tool(tool) => {
                Some(json!([tool.call_id, tool.status, tool.output]))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        json!(calls),
        json!([
            ["again", "completed", "a's words"],
            ["other", "completed", "b's words"],
            ["again", "error", "No such file."],
            // Pi answers a call without a result itself, with these words.
            ["lost", "error", "No result provided"]
        ])
    );
}

/// A row says which model wrote it only when the source knows. No signature goes out on a
/// guess, and no real provider's name is made up.
#[tokio::test]
async fn a_reply_of_an_unknown_model_keeps_its_words_and_loses_its_reasoning() {
    let content = json!([{"type":"thinking","thinking":"Private.","signature":"signed"},
        {"type":"text","text":"Said."}]);
    let (rig, border) = claude_chat(vec![
        ("user", json!("Hello.")),
        ("assistant", content),
        ("user", json!("Go on.")),
    ])
    .await;
    let at = border.ordinal as usize + 1;
    for model in ["", "<synthetic>"] {
        rig.host.rows.lock().unwrap()[at]["model"] = json!(model);
        let rows = moved_to_model(&rig, &border, "anthropic", "claude-haiku-5-5").await;
        let reply = &rows[1]["message"];
        assert_eq!(reply["content"], json!([{"type":"text","text":"Said."}]));
        assert_eq!(reply["provider"], "thalamus-unknown");
        assert!(!json!(rows).to_string().contains("Private."), "{model:?}");
    }
}

/// A move that names no border would number Pi's messages from 1 and lose the chat's sealed
/// ones. It is refused as before Pi could take a chat, whether sealed history is on or not.
#[tokio::test]
async fn a_move_to_pi_without_a_border_is_refused() {
    let shape = Shape::Opencode2;
    let rig = source_of(shape, chat(shape, 3), per_turn(shape)).await;
    let root = tempfile::tempdir().unwrap();
    rig.runner
        .set_harness_move_root(root.path().canonicalize().unwrap());
    let request = |to: &str, dry_run: bool| Translate {
        session_ref: rig.key.clone(),
        to: to.into(),
        model: target_model(),
        session_name: Some("chat".into()),
        through_mid: Some("any".into()),
        dry_run,
        border: None,
    };
    for dry_run in [false, true] {
        let pi = rig.runner.translate(request("pi", dry_run)).await;
        let unknown = rig.runner.translate(request("unknown", dry_run)).await;
        let (pi, unknown) = (pi.unwrap_err(), unknown.unwrap_err());
        assert_eq!(pi.code, "harness_move_not_supported");
        assert_eq!(json!(pi), json!(unknown));
    }
    assert_eq!(move_rows(&rig), 0);
}

/// The preview of a move names the messages that the move then writes.
#[tokio::test]
async fn the_ids_of_a_move_to_pi_follow_from_the_source() {
    let (rig, border) = rich_source(Shape::ClaudeCode).await;
    let ids = async || -> Vec<Value> {
        let output = moved(&rig, Direction::ToPi, Some(&border)).await.unwrap();
        output.rows.iter().map(|row| row["id"].clone()).collect()
    };
    let first = ids().await;
    assert_eq!(first, ids().await);
    let different: std::collections::BTreeSet<String> =
        first.iter().map(Value::to_string).collect();
    assert_eq!(different.len(), first.len());
}
