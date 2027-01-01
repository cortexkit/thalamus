//! The move list of version 2: what each destination row was made from.
use super::*;

/// A turn with what a translation has to take apart: a message with two texts and a picture,
/// signed reasoning, two calls of which one answers with two pictures, a text sent during the
/// turn, and an answer with two texts. On OpenCode 2 a row no other harness has stands inside.
fn rich(shape: Shape, first: usize, at: u64) -> Vec<Value> {
    let id = |n: usize| crate::runner::compaction::rig::mid(first + n);
    let time = |n: u64| json!({"created":at + n});
    if shape == Shape::ClaudeCode {
        let picture =
            json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}});
        let user = |n: usize, content: Value| {
            json!({"id":id(n),"type":"message","role":"user",
                "message":{"role":"user","content":content},"time":time(n as u64)})
        };
        let reply = |n: usize, content: Value| {
            json!({"id":id(n),"type":"message","role":"assistant",
                "message":{"role":"assistant","content":content},"time":time(n as u64),
                "model":"claude-opus-5"})
        };
        return vec![
            user(
                0,
                json!([{"type":"text","text":"What is on this picture?"}, picture,
                {"type":"text","text":"A report from another module."}]),
            ),
            reply(
                1,
                json!([
                    {"type":"thinking","thinking":"Two calls will do.","signature":"signed-by-the-model"},
                    {"type":"text","text":"I'll look."},
                    {"type":"tool_use","id":"call_pictures","name":"mcp__thalamus__read","input":{"path":"a"}},
                    {"type":"tool_use","id":"call_words","name":"mcp__thalamus__read","input":{"path":"b"}},
                ]),
            ),
            user(
                2,
                json!([
                    {"type":"tool_result","tool_use_id":"call_pictures","content":[
                        {"type":"text","text":"Two pictures."}, picture, picture]},
                    {"type":"tool_result","tool_use_id":"call_words","content":"Only words."},
                    {"type":"text","text":"And one more thing."},
                ]),
            ),
            reply(
                3,
                json!([{"type":"text","text":"It is a dot."},
                {"type":"text","text":"Nothing else."}]),
            ),
        ];
    }
    let file =
        json!({"type":"file","mime":"image/png","uri":format!("data:image/png;base64,{PNG}")});
    let done = |id: &str, path: &str, content: Value| {
        json!({"type":"tool","id":id,"name":"read","state":{"status":"completed",
            "input":{"path":path},"content":content}})
    };
    let model = json!({"providerID":"anthropic","id":"claude-opus-5"});
    vec![
        json!({"id":id(0),"type":"user","time":time(0),"text":"What is on this picture?",
            "files":[{"mime":"image/png","data":PNG,"source":{"type":"inline"}}]}),
        json!({"id":id(1),"type":"user","time":time(1),"text":"A report from another module."}),
        json!({"id":id(2),"type":"assistant","time":{"created":at + 2,"completed":at + 2},
        "model":model,"content":[
            {"type":"reasoning","text":"Two calls will do.","native":{"signature":"signed-by-the-model"}},
            {"type":"text","text":"I'll look."},
            done("call_pictures","a",json!([{"type":"text","text":"Two pictures."}, file, file])),
            done("call_words","b",json!([{"type":"text","text":"Only words."}])),
        ]}),
        json!({"id":id(3),"type":"system","time":time(3),"text":"A note only this host has."}),
        json!({"id":id(4),"type":"user","time":time(4),"text":"And one more thing."}),
        json!({"id":id(5),"type":"assistant","time":{"created":at + 5,"completed":at + 5},
            "model":model,"content":[{"type":"text","text":"It is a dot."},
                {"type":"text","text":"Nothing else."}]}),
    ]
}

/// A chat whose turn after the border is [`rich`], with a turn after it that the view keeps.
pub(super) async fn rich_source(shape: Shape) -> (Rig, Border) {
    rich_source_with(shape, |_| {}).await
}

/// [`rich_source`], whose [`rich`] turn `change` alters first.
async fn rich_source_with(shape: Shape, change: impl FnOnce(&mut [Value])) -> (Rig, Border) {
    let turn = per_turn(shape);
    let mut rows = chat(shape, 2);
    let first = rows.len();
    let mut added = rich(shape, first, 5_000);
    change(&mut added);
    rows.extend(added);
    for (n, mut row) in chat(shape, 1).into_iter().enumerate() {
        row["id"] = json!(crate::runner::compaction::rig::mid(rows.len()));
        row["time"]["created"] = json!(6_000 + n);
        rows.push(row);
    }
    let rig = source_of(shape, rows, turn).await;
    let border = border(&rig, 2 * turn as u64);
    (rig, border)
}

/// The list's rows as `[role, part ids, what each source entry gave]`, with source entries
/// numbered from the border.
pub(super) fn origins(list: &MoveList2) -> Vec<Value> {
    let from = list.sealed_through.ordinal;
    list.messages
        .iter()
        .map(|row| {
            let parts: Vec<_> = row.entry.parts.iter().map(|part| &part.id).collect();
            let source: Vec<_> = row
                .source
                .iter()
                .flatten()
                .map(|entry| {
                    let parts: Vec<_> = entry
                        .parts
                        .iter()
                        .map(|part| match &part.attachments {
                            None => json!([part.id, part.to]),
                            Some(files) => json!([
                                part.id,
                                part.to,
                                files
                                    .iter()
                                    .map(|file| json!([file.id, file.to]))
                                    .collect::<Vec<_>>()
                            ]),
                        })
                        .collect();
                    json!([entry.ordinal - from, parts])
                })
                .collect();
            json!([row.entry.role, parts, source])
        })
        .collect()
}

/// OpenCode 2 refuses a whole import for one finished call whose content is an empty list.
#[tokio::test]
async fn harness_move_gives_opencode_an_empty_text_for_an_answer_without_content() {
    let (rig, border) = rich_source_with(Shape::ClaudeCode, |rows| {
        let results = &mut rows[2]["message"]["content"];
        results[0]["content"] = json!([]);
        results[1]["content"] = json!("");
    })
    .await;
    let moved = moved(&rig, Direction::ToOpenCode, Some(&border))
        .await
        .unwrap();
    let states: Vec<&Value> = moved
        .rows
        .iter()
        .flat_map(|row| row["content"].as_array().into_iter().flatten())
        .filter(|part| {
            ["call_pictures", "call_words"]
                .iter()
                .any(|id| part["id"] == *id)
        })
        .map(|part| &part["state"])
        .collect();
    assert_eq!(states.len(), 2);
    for state in states {
        assert_eq!(state["status"], "completed");
        assert_eq!(state["content"], json!([{"type":"text","text":""}]));
    }
}

#[tokio::test]
async fn harness_move_list_names_where_every_part_came_from() {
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
            // The results are a message of their own; the host's own note has no counterpart.
            ["user", [], [[3, []], [4, [["text", []]]]]],
            ["user", ["0"], [[5, [["text", ["0"]]]]]],
            ["assistant", ["0", "1"], [[6, [["0", ["0"]], ["1", ["1"]]]]]],
        ]),
        json!([
            [
                "user",
                ["text", "file:0"],
                [[1, [["0", ["text"]], ["1", ["file:0"]]]]]
            ],
            ["user", ["text"], [[1, [["2", ["text"]]]]]],
            [
                "assistant",
                ["0", "1", "2", "3"],
                [
                    [
                        2,
                        [
                            ["0", ["0"]],
                            ["1", ["1"]],
                            ["call_pictures", ["2"]],
                            ["call_words", ["3"]]
                        ]
                    ],
                    [3, []]
                ]
            ],
            ["user", ["text"], [[3, [["2", ["text"]]]]]],
            ["assistant", ["0", "1"], [[4, [["0", ["0"]], ["1", ["1"]]]]]],
        ]),
        json!([
            [
                "user",
                ["0", "1"],
                [[1, [["text", ["0"]], ["file:0", ["1"]]]]]
            ],
            ["user", ["0"], [[2, [["text", ["0"]]]]]],
            [
                "assistant",
                ["0", "call_pictures", "call_words"],
                [[
                    3,
                    [
                        ["0", []],
                        ["1", ["0"]],
                        ["2", ["call_pictures"], [["1", ["0"]], ["2", ["1"]]]],
                        ["3", ["call_words"]]
                    ]
                ]]
            ],
            ["user", [], [[3, []]]],
            ["user", [], [[3, []], [4, [["text", []]]]]],
            ["user", ["0"], [[5, [["text", ["0"]]]]]],
            ["assistant", ["0"], [[6, [["0", []], ["1", []]]]]],
        ]),
        json!([
            ["user", ["0", "1"], [[1, [["0", ["0"]], ["1", ["1"]]]]]],
            ["user", ["0"], [[1, [["2", ["0"]]]]]],
            [
                "assistant",
                ["0", "call_pictures", "call_words"],
                [[
                    2,
                    [
                        ["0", []],
                        ["1", ["0"]],
                        [
                            "call_pictures",
                            ["call_pictures"],
                            [["1", ["0"]], ["2", ["1"]]]
                        ],
                        ["call_words", ["call_words"]]
                    ]
                ]]
            ],
            ["user", [], [[3, []]]],
            ["user", [], [[3, []]]],
            ["user", ["0"], [[3, [["2", ["0"]]]]]],
            ["assistant", ["0"], [[4, [["0", []], ["1", []]]]]],
        ]),
    ];
    for ((shape, direction), expected) in DIRECTIONS.into_iter().zip(expected) {
        let case = format!("{shape:?} to {}", direction.target());
        let (rig, border) = rich_source(shape).await;
        let list = moved(&rig, direction, Some(&border))
            .await
            .unwrap()
            .sealed
            .unwrap();
        let rows = origins(&list);
        let expected = expected.as_array().unwrap();
        for (at, row) in expected.iter().enumerate() {
            assert_eq!(&rows[at], row, "{case}, row {at}: {rows:#?}");
        }
        assert_eq!(list.messages[0].entry.ordinal, border.ordinal + 1, "{case}");
        assert_eq!(
            list.sealed_through.tag_checkpoint, border.tag_checkpoint,
            "{case}"
        );
        assert_eq!(list.source_harness, shape.harness());
        let newest = list.messages.last().unwrap();
        assert_eq!(list.newest.digest, newest.entry.digest, "{case}");
        assert_eq!(
            list.view.as_ref(),
            rig.stored().views.applied.as_ref(),
            "{case}: the source's applied view travels unchanged"
        );
        assert!(list.view.is_some(), "{case}");
        // The provider picks the first view's settings and memories by the project.
        let project = list.project.as_ref().unwrap();
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        assert_eq!(project.id, "prj_colors");
        assert_eq!(project.root, session.project_root);
        // Every text of the person keeps a number of its own.
        for text in [
            "What is on this picture?",
            "A report from another module.",
            "And one more thing.",
        ] {
            let numbered = list
                .messages
                .iter()
                .flat_map(|row| &row.entry.parts)
                .filter(|part| {
                    part.tag.is_some()
                        && matches!(&part.body, cortexkit_role_compaction::part::PartBody::Text { text: own } if &**own == text)
                })
                .count();
            assert_eq!(numbered, 1, "{case}: {text}");
        }
        cortexkit_role_compaction::move_list::check(&list).unwrap();
        let wire = serde_json::to_vec(&list).unwrap();
        assert_eq!(
            serde_json::from_slice::<MoveList2>(&wire).unwrap(),
            list,
            "{case}"
        );
    }
}

/// The list promises the entries the destination will serve: after the start they are read
/// back and compared, marks included.
#[tokio::test]
async fn harness_move_list_rows_are_what_the_destination_serves() {
    let (system, tools) = surface();
    for (shape, direction) in &HOSTED {
        let (source, border) = rich_source(*shape).await;
        let turn = per_turn(*shape);
        source.deliver_with(
            "room-module",
            2 * turn,
            json!({"marks":{"notice":true},"notice_maps":true}),
        );
        let output = moved(&source, *direction, Some(&border)).await.unwrap();
        let mut rig = destination(*direction, &output, &border, FirstCut::Marker).await;
        output
            .finished
            .list
            .messages
            .publish_display(&rig.runner.store, &rig.key, || {})
            .unwrap();
        rig.step(&system, &tools).await;
        rig.runner.fill_numbers_now(&rig.key).await;
        let body = json!({"method":"session.entries","params":{
            "select":{"by":"after","after_ordinal":border.ordinal},"detail":"compact"}})
        .to_string();
        let page = Box::pin(rig.runner.dispatch(&rig.provider, body.as_bytes()))
            .await
            .unwrap();
        let page: Value = serde_json::from_str(&page).unwrap();
        let served = without_tokens(page["entries"].clone());
        let list = output.sealed.unwrap();
        assert_eq!(served.as_array().unwrap().len(), list.messages.len());
        for (served, row) in served.as_array().unwrap().iter().zip(&list.messages) {
            assert_eq!(
                served,
                &json!(row.entry),
                "{} {}",
                direction.target(),
                row.entry.ordinal
            );
        }
        assert!(
            json!(list.messages[0].entry)["notice"].is_object(),
            "the message's mark is missing from {:?}",
            list.messages[0].entry
        );
        rig.version += 1;
    }
}

/// A list that says something else than what was written is refused, with the first source
/// entry it is wrong about.
#[tokio::test]
async fn harness_move_refuses_a_list_that_differs_from_the_staged_messages() {
    type Change = fn(&mut MoveList2);
    let cases: [(&str, u64, Change); 5] = [
        ("two results under each other's call", 3, |list| {
            let row = &mut list.messages[2];
            let parts = &mut row.source.as_mut().unwrap()[0].parts;
            let to = std::mem::take(&mut parts[2].to);
            parts[2].to = std::mem::replace(&mut parts[3].to, to);
        }),
        ("a text named as another one", 1, |list| {
            let source = list.messages[0].source.as_mut().unwrap();
            source[0].parts[0].to = vec!["1".into()];
            source[0].parts[1].to = vec!["0".into()];
        }),
        ("a part left out", 3, |list| {
            list.messages[2].source.as_mut().unwrap()[0].parts.remove(1);
        }),
        ("a picture that isn't there", 3, |list| {
            let part = &mut list.messages[2].source.as_mut().unwrap()[0].parts[2];
            let to = vec!["7".into()];
            part.attachments = Some(vec![
                cortexkit_role_compaction::move_list::SourceAttachment::new("1", to.clone()),
                cortexkit_role_compaction::move_list::SourceAttachment::new("2", to),
            ]);
        }),
        ("a number one higher", 6, |list| {
            let part = &mut list.messages[5].entry.parts[0];
            part.tag = part.tag.map(|tag| tag + 1);
        }),
    ];
    let (rig, border) = rich_source(Shape::Opencode2).await;
    for (case, at, change) in cases {
        let refusal = moved_with(&rig, Direction::ToClaude, Some(&border), change)
            .await
            .err()
            .unwrap_or_else(|| panic!("{case} was accepted"));
        assert_eq!(refusal.code, "harness_move_numbering_differs", "{case}");
        assert_eq!(
            refusal.detail,
            Some(json!({"source_entry": border.ordinal + at})),
            "{case}"
        );
    }
}

#[tokio::test]
async fn harness_move_leaves_nothing_staged_when_the_numbering_differs() {
    let direction = Direction::ToClaude;
    let (rig, border) = rich_source(Shape::Opencode2).await;
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    rig.rewrite(|session| session.project_root = root.to_str().unwrap().into());
    rig.runner.set_harness_move_root(root.clone());
    // Only an idle chat moves, and the rig never ends the run its steps belong to.
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_run SET summary=json_set(summary,'$.state','completed'),
                    record=json_set(record,'$.state','completed') WHERE session_ref=?1",
                [&rig.key],
            )?;
            tx.tx.execute(
                "UPDATE harness_runner_send SET record=json_set(record,'$.delivered',
                    json('{\"as\":\"turn\",\"ref\":\"landed\"}')) WHERE session_ref=?1",
                [&rig.key],
            )
        })
        .unwrap();
    let head = rig
        .runner
        .store
        .snapshot(&rig.key, |tx| Head::read(tx, direction))
        .unwrap()
        .unwrap();
    let request = MoveFixture {
        session_ref: rig.key.clone(),
        to: HARNESS.into(),
        model: target_model(),
        session_name: Some("moved-chat".into()),
        through_mid: None,
        border: Some(border.clone()),
    };
    let (_, intent, _, _) = record_sealed(&rig.runner, direction, &request).unwrap();
    let files = Files::new(&root, &intent, hosts());
    std::fs::write(root.join(".test-swap-staged-messages"), "").unwrap();
    let refusal = rig
        .runner
        .stage_translation(&files, &head, &rig.key, &intent)
        .await
        .err()
        .expect("the changed messages were staged");
    assert_eq!(
        refusal.code, "harness_move_numbering_differs",
        "{refusal:?}"
    );
    assert_eq!(
        refusal.detail,
        Some(json!({"source_entry": border.ordinal + 1}))
    );
    assert!(!files.staged_file.exists());
    assert!(!files.staged_list.exists());
    assert!(!files.spool.exists());
    rig.runner
        .abort_translation(Abort {
            session_ref: rig.key.clone(),
        })
        .await
        .unwrap();
    assert_eq!(move_rows(&rig), 0);
}

/// The newest message is what the view's cut covers, and nothing is in use after it.
#[tokio::test]
async fn harness_move_list_of_a_chat_with_nothing_after_the_cuts_group() {
    for (shape, direction) in DIRECTIONS {
        let case = format!("{shape:?} to {}", direction.target());
        let turn = per_turn(shape);
        let rig = source_of(shape, chat(shape, 3), turn).await;
        let newest = numbers(&rig).last().unwrap().clone();
        let mut stored = rig.stored();
        Arc::make_mut(&mut stored.views).applied = Some(View::seal(
            rig.version + 1,
            vec![Edit::new(
                rig.version + 1,
                EditOp::Cut {
                    through: newest.1.clone(),
                },
            )],
        ));
        rig.compaction()
            .sessions
            .store_for_test()
            .put(&rig.key, &stored)
            .unwrap();
        let many = moved(&rig, direction, Some(&border(&rig, 2 * turn as u64)))
            .await
            .unwrap();
        let list = many.sealed.unwrap();
        let last = &list.messages.last().unwrap().entry;
        assert!(list.messages.len() > 1, "{case}");
        assert!(
            many.finished
                .cut
                .as_ref()
                .is_none_or(|cut| cut.ordinal < last.ordinal),
            "{case}"
        );
        assert_eq!(list.source_newest.mid, newest.1, "{case}");
        assert_eq!(list.source_newest.ordinal, newest.0, "{case}");
        // The entire prefix can be sealed. No marker hides the one remaining
        // answer, which keeps its place in the complete chat.
        let output = moved(&rig, direction, Some(&border(&rig, newest.0 - 1)))
            .await
            .unwrap();
        assert!(
            output.finished.after_border.unwrap().marker.is_none(),
            "{case}"
        );
        let last = output.sealed.unwrap();
        assert_eq!(last.messages.len(), 1, "{case}");
        assert_eq!(last.messages[0].entry.ordinal, newest.0, "{case}");
        assert_eq!(last.source_newest.mid, newest.1, "{case}");
        assert_eq!(last.sealed_through.ordinal, newest.0 - 1, "{case}");
    }
}

/// A message two modules wrote becomes two rows, and each keeps its own sender.
#[tokio::test]
async fn harness_move_split_rows_keep_their_senders() {
    let shape = Shape::ClaudeCode;
    for direction in [Direction::ToOpenCode, Direction::ToAntigravity] {
        let (rig, border) = rich_source(shape).await;
        let n = 2 * per_turn(shape);
        rig.deliver_text(
            "prefrontal-core",
            n,
            901,
            "What is on this picture?",
            json!({"client_message_id":"typed-1"}),
        );
        rig.deliver_text(
            "report-module",
            n,
            902,
            "A report from another module.",
            json!({"client_message_id":"typed-2","marks":{"notice":true},"notice_maps":true}),
        );
        let output = moved(&rig, direction, Some(&border)).await.unwrap();
        let store = &rig.runner.store;
        let destination = "session-split";
        output
            .finished
            .list
            .messages
            .publish_display(store, destination, || {})
            .unwrap();
        let list = output.sealed.unwrap();
        let marks: Vec<_> = list.messages[..2]
            .iter()
            .map(|row| {
                let facts = store
                    .read(destination, |tx| tx.message_send_facts(&row.entry.mid))
                    .unwrap();
                json!([
                    facts.sender,
                    facts.marks.notice,
                    facts.send_id.is_some(),
                    facts.client_message_id
                ])
            })
            .collect();
        assert_eq!(
            json!(marks),
            json!([
                ["prefrontal-core", false, true, "typed-1"],
                ["report-module", true, false, null]
            ]),
            "{}",
            direction.target()
        );
        let written: Vec<_> = list.messages[..2]
            .iter()
            .map(|row| row.entry.written_at)
            .collect();
        assert_eq!(written, [5_000, 5_000]);
    }
}

/// The published samples (`test-vectors/thalamus-move-list-v2.6`) are the lists of the chats
/// above, as staging writes them. With `THALAMUS_PRINT_MOVE_LISTS` set the test prints them
/// instead, one line each, for a new version of the set.
#[tokio::test]
async fn harness_move_lists_match_the_published_samples() {
    let samples = [
        (
            "opencode2-to-claude-code.json",
            include_str!(
                "../../../../test-vectors/thalamus-move-list-v2.6/opencode2-to-claude-code.json"
            ),
        ),
        (
            "claude-code-to-opencode2.json",
            include_str!(
                "../../../../test-vectors/thalamus-move-list-v2.6/claude-code-to-opencode2.json"
            ),
        ),
        (
            "opencode2-to-antigravity.json",
            include_str!(
                "../../../../test-vectors/thalamus-move-list-v2.6/opencode2-to-antigravity.json"
            ),
        ),
        (
            "claude-code-to-antigravity.json",
            include_str!(
                "../../../../test-vectors/thalamus-move-list-v2.6/claude-code-to-antigravity.json"
            ),
        ),
    ];
    let print = std::env::var_os("THALAMUS_PRINT_MOVE_LISTS").is_some();
    for ((shape, direction), (name, published)) in DIRECTIONS.into_iter().zip(samples) {
        let (rig, border) = rich_source(shape).await;
        let list = moved(&rig, direction, Some(&border))
            .await
            .unwrap()
            .sealed
            .unwrap();
        let written = serde_json::to_string(&list).unwrap() + "\n";
        if print {
            print!("MOVE-LIST {name} {written}");
        } else {
            assert_eq!(written, published, "{name}");
        }
    }
}

/// Put `view` in force at the source, as if its provider had handed it over.
pub(super) fn apply_at_source(rig: &Rig, through: &str) {
    let mut stored = rig.stored();
    Arc::make_mut(&mut stored.views).applied = Some(first_view(rig.version + 1, through));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
}

/// The places, among the rows and the marker the translation wrote, where the marker stands.
fn marker_places(direction: Direction, output: &Output) -> Vec<usize> {
    let written: Vec<Value> = match direction {
        Direction::ToOpenCode => serde_json::from_slice::<Value>(&output.bytes).unwrap()
            ["messages"]
            .as_array()
            .unwrap()
            .clone(),
        Direction::ToClaude => {
            let mut file = tempfile::NamedTempFile::new().unwrap();
            file.write_all(&output.bytes).unwrap();
            let mut journal = Journal::new(file.path());
            journal.refresh().unwrap();
            journal.transcript(true, None).unwrap().unwrap()
        }
        Direction::ToAntigravity | Direction::ToPi => {
            unreachable!("Antigravity's steps hold no marker, and Pi has a test of its own")
        }
    };
    written
        .iter()
        .enumerate()
        .filter(|(_, row)| row["type"] == "compaction")
        .map(|(at, _)| at)
        .collect()
}

/// The marker stands where the provider's first view cuts: after the last row that holds only
/// messages the source's view covers, and never between a call and its result.
#[tokio::test]
async fn harness_move_marker_stands_where_the_provider_cuts() {
    let (opencode, claude) = (Shape::Opencode2, Shape::ClaudeCode);
    // The source message the view cuts at, counted from the border, and the rows before the
    // marker; `None` for no marker.
    let cases = [
        ("two prompts, both covered", opencode, 2, Some(2)),
        ("the first of two prompts in a row", opencode, 1, Some(1)),
        (
            "a call whose result stands with an uncovered note",
            opencode,
            3,
            Some(2),
        ),
        ("the turn's end", opencode, 6, Some(6)),
        ("a message that became two rows", claude, 1, Some(2)),
        (
            "a call whose result is in the next message",
            claude,
            2,
            Some(2),
        ),
        (
            "results, and a text sent during the turn",
            claude,
            3,
            Some(4),
        ),
    ];
    for (case, shape, cut, rows) in cases {
        let direction = if shape == claude {
            Direction::ToOpenCode
        } else {
            Direction::ToClaude
        };
        let (rig, border) = rich_source(shape).await;
        let through = crate::runner::compaction::rig::mid(border.ordinal as usize + cut - 1);
        apply_at_source(&rig, &through);
        let output = moved(&rig, direction, Some(&border)).await.unwrap();
        assert_eq!(
            marker_places(direction, &output),
            rows.into_iter().collect::<Vec<_>>(),
            "{case}"
        );
        let list = output.sealed.as_ref().unwrap();
        let settled = output.finished.after_border.as_ref().unwrap();
        assert_eq!(settled.marker.is_some(), rows.is_some(), "{case}");
        let before = &list.messages[..rows.unwrap_or(0)];
        assert_eq!(
            output.finished.cut.as_ref().map(|cut| &cut.mid),
            before.last().map(|row| &row.entry.mid),
            "{case}"
        );
        // The marker says the highest number up to it.
        let high = before
            .iter()
            .flat_map(|row| &row.entry.parts)
            .filter_map(|part| part.tag)
            .max();
        assert_eq!(
            settled.checkpoint,
            high.unwrap_or(border.tag_checkpoint),
            "{case}"
        );
    }
}

/// Hand `view` over as the session's provider does.
async fn apply(rig: &Rig, view: &View) -> Value {
    let body = json!({"method":"session.apply_view","params":{"view":view}}).to_string();
    let answer = Box::pin(rig.runner.dispatch(&rig.provider, body.as_bytes()))
        .await
        .unwrap();
    serde_json::from_str(&answer).unwrap()
}

async fn applied(rig: &Rig) -> Value {
    let body = json!({"method":"session.applied_view","params":{}}).to_string();
    let answer = Box::pin(rig.runner.dispatch(&rig.provider, body.as_bytes()))
        .await
        .unwrap();
    serde_json::from_str(&answer).unwrap()
}

/// The numbers of the session's own messages, by message.
async fn tags(rig: &Rig) -> Vec<(String, Vec<u64>)> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, whole, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    whole
        .iter()
        .map(|entry| {
            let tags = entry.parts.iter().filter_map(|part| part.tag).collect();
            (entry.mid.clone(), tags)
        })
        .collect()
}

/// A chat with nothing covered after the border has no marker, and its view cuts at the
/// border's own message: everything the destination holds is in use, also after a restart.
#[tokio::test]
async fn harness_move_destination_takes_a_view_that_cuts_at_the_border() {
    let (system, tools) = surface();
    let (source, start) = rich_source(Shape::Opencode2).await;
    // The view covers a reply with calls and not the note after it, which stands in the row of
    // the calls' results.
    let border = border(&source, start.ordinal + 2);
    apply_at_source(
        &source,
        &crate::runner::compaction::rig::mid(border.ordinal as usize),
    );
    let output = moved(&source, Direction::ToClaude, Some(&border))
        .await
        .unwrap();
    assert!(output.finished.cut.is_none());
    let mut rig = destination(Direction::ToClaude, &output, &border, FirstCut::Marker).await;
    for restarted in [false, true] {
        if restarted {
            rig.restart();
        }
        let step = rig.step(&system, &tools).await;
        assert_eq!(step.view_version, Some(1), "restarted={restarted}");
        let (rows, entries, _) = {
            let session = rig.runner.session(&rig.key).unwrap().unwrap();
            rig.runner
                .compaction_transcript(&rig.key, &session)
                .await
                .unwrap()
        };
        assert_eq!(
            entries[0].ordinal,
            border.ordinal + 1,
            "restarted={restarted}"
        );
        assert_eq!(rows.len(), rig.next(), "restarted={restarted}");
        let answer = applied(&rig).await;
        let cut = answer["view"]["edits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|edit| edit["op"] == "cut")
            .unwrap();
        assert_eq!(cut["through"], border.mid, "{answer}");
        assert!(rig.host.marker_asks.lock().unwrap().is_empty());
        take_turn(&mut rig).await;
    }
    reads_answer_from_the_border(&rig, &border).await;
}

/// Views may cut anywhere from the border on, in either direction, and nowhere else.
#[tokio::test]
async fn harness_move_destination_takes_every_cut_from_the_border_on() {
    let (system, tools) = surface();
    for (shape, direction) in &HOSTED {
        let (source, border) = rich_source(*shape).await;
        let output = moved(&source, *direction, Some(&border)).await.unwrap();
        let list = output.sealed.as_ref().unwrap();
        let marker = marker_cut(&output, &border);
        let mut rig = destination(*direction, &output, &border, FirstCut::Marker).await;
        assert_eq!(rig.step(&system, &tools).await.view_version, Some(1));
        // The marker already stands where the view cuts.
        rig.notice_pass().await;
        assert!(rig.host.marker_asks.lock().unwrap().is_empty());
        let numbers = tags(&rig).await;
        let listed: Vec<_> = list
            .messages
            .iter()
            .map(|row| {
                let tags = row.entry.parts.iter().filter_map(|part| part.tag).collect();
                (row.entry.mid.clone(), tags)
            })
            .collect();
        assert_eq!(numbers, listed);

        let refused = json!({"answer":"refused",
            "refusal":{"code":"cut_before_move","moved_through":border.mid}});
        let mut uncut = first_view(2, &marker);
        uncut = View::seal(2, uncut.edits[..1].to_vec());
        assert_eq!(apply(&rig, &uncut).await, refused, "no cut");
        assert_eq!(
            apply(&rig, &first_view(2, "msg_closed")).await,
            refused,
            "a closed message"
        );
        // An earlier cut brings messages back into use, with the numbers they had.
        let mut version = 1;
        for through in [&list.messages[0].entry.mid, &border.mid, &marker] {
            version += 1;
            let answer = apply(&rig, &first_view(version, through)).await;
            assert_eq!(answer, json!({"answer":"accepted"}), "{through}");
            let step = rig.step(&system, &tools).await;
            assert_eq!(step.view_version, Some(version), "{through}");
            assert_eq!(tags(&rig).await, numbers, "{through}");
        }
    }
}

/// The first view's checkpoint is the number the destination counts on from, and a first view
/// that cuts later than the marker is an ordinary later cut.
#[tokio::test]
async fn harness_move_destination_checks_its_first_view() {
    let (system, tools) = surface();
    let (source, border) = rich_source(Shape::ClaudeCode).await;
    let direction = Direction::ToOpenCode;
    let output = moved(&source, direction, Some(&border)).await.unwrap();
    let list = output.sealed.as_ref().unwrap();
    let above = provider_checkpoint(list);
    for wrong in [above - 1, above + 1] {
        let view = first_view(1, &marker_cut(&output, &border));
        let mut rig = destination_with(direction, &output, &border, view, wrong).await;
        let refusal = rig.try_step(&system, &tools).await.unwrap_err();
        assert!(refusal.message.contains("checkpoint"), "{refusal:?}");
    }
    let mut rig = destination_with(
        direction,
        &output,
        &border,
        first_view(1, "msg_closed"),
        above,
    )
    .await;
    let refusal = rig.try_step(&system, &tools).await.unwrap_err();
    assert!(refusal.message.contains("CutBeforeMove"), "{refusal:?}");

    let later = &list.messages[list.messages.len() - 2].entry.mid;
    assert_ne!(*later, marker_cut(&output, &border));
    let mut rig = destination_with(direction, &output, &border, first_view(1, later), above).await;
    assert_eq!(rig.step(&system, &tools).await.view_version, Some(1));
    rig.notice_pass().await;
    assert_eq!(rig.host.marker_asks.lock().unwrap().len(), 1);
}

/// A chat whose undo removed its highest numbers: no new part takes one of them again, at
/// the destination or when it is read back.
#[tokio::test]
async fn harness_move_destination_never_reuses_a_number_the_chat_gave() {
    let (system, tools) = surface();
    for (shape, direction) in &HOSTED {
        let turn = per_turn(*shape);
        let mut source = source_of(*shape, chat(*shape, turns(*shape)), 2 * turn).await;
        let added = take_turn(&mut source).await;
        undo(&source, added).await;
        source.index();
        let border = border(&source, 4 * turn as u64);
        let output = moved(&source, *direction, Some(&border)).await.unwrap();
        let list = output.sealed.as_ref().unwrap();
        let highest = output.finished.after_border.as_ref().unwrap().high;
        let above = provider_checkpoint(list);
        assert!(
            above > highest,
            "the undo left no gap: {above} and {highest}"
        );
        assert_eq!(list.tag_floor, Some(above));
        let mut rig = destination(*direction, &output, &border, FirstCut::Marker).await;
        rig.step(&system, &tools).await;
        let added = take_turn(&mut rig).await;
        let numbers = tags(&rig).await;
        let new: Vec<_> = numbers[list.messages.len()..]
            .iter()
            .flat_map(|(_, tags)| tags)
            .collect();
        assert_eq!(*new[0], above + 1);
        // The numbers between `highest` and `above` belong to no message here. The numbering of
        // what a view keeps starts from its cut, so one view cuts at the newest moved message,
        // right before those numbers, and one after it. A restart reads each again.
        for kept in [added, 1] {
            rig.hand_over(kept).await;
            let step = rig.step(&system, &tools).await;
            assert_eq!(step.view_version, Some(rig.version), "{kept} kept");
            rig.restart();
            take_turn(&mut rig).await;
            assert_eq!(tags(&rig).await[..numbers.len()], numbers, "{kept} kept");
            reads_answer_from_the_border(&rig, &border).await;
        }
    }
}

/// Claude Code's session file has one time for all messages of the same content, and one for the
/// prompts of a request. The move list gives each row the time its source message was written, as
/// the source's index has it: a chat's messages keep their times whatever harness holds them.
#[tokio::test]
async fn harness_move_lists_every_message_with_the_time_it_was_written() {
    let shape = Shape::Opencode2;
    let turn = per_turn(shape);
    let mut rows = chat(shape, turns(shape));
    for at in (turn - 1..rows.len()).step_by(turn) {
        rows[at]["content"] = json!([{"type":"text","text":"Done."}]);
    }
    let repeated = rows[turn + 1]["content"].clone();
    for at in (turn + 1..rows.len()).step_by(turn) {
        rows[at]["content"] = repeated.clone();
    }
    let rig = source_of(shape, rows.clone(), 2 * turn).await;
    let border = border(&rig, 4 * turn as u64);
    let output = moved(&rig, Direction::ToClaude, Some(&border))
        .await
        .unwrap();
    let list = output.sealed.unwrap();
    assert_eq!(list.messages.len(), output.rows.len());
    let mut redated = 0;
    for (row, written) in list.messages.iter().zip(&output.rows) {
        let source = &row.source.as_ref().unwrap()[0];
        let own = &rows[source.ordinal as usize - 1];
        assert_eq!(row.entry.written_at, own["time"]["created"], "{written}");
        redated += usize::from(row.entry.written_at != written["time"]["created"]);
    }
    assert!(
        redated > 0,
        "the file dates every message as the source did"
    );
}

/// Every entry after number `after`, as `session.entries` serves the chat to its provider.
async fn served(rig: &Rig, mut after: u64) -> Vec<(u64, String)> {
    let mut served = Vec::new();
    loop {
        let page = entries(rig, json!({"by":"after","after_ordinal":after}))
            .await
            .unwrap();
        served.extend(page["entries"].as_array().unwrap().iter().map(|entry| {
            (
                entry["ordinal"].as_u64().unwrap(),
                entry["mid"].as_str().unwrap().to_owned(),
            )
        }));
        match page["next_after"].as_u64() {
            Some(next) => after = next,
            None => return served,
        }
    }
}

/// The runner's index numbers some messages differently from `session.entries`: it lacks the
/// messages a restart left behind and also holds entries the runner wrote itself. A provider
/// knows only the numbers it is served, so the border and the list name those, and the
/// destination serves the closed messages under them.
#[tokio::test]
async fn harness_move_names_every_message_by_the_number_it_is_served_under() {
    use crate::runner::compaction::rig::mid;
    let shape = Shape::Opencode2;
    // Two leftovers before the border, a cut-off reply and the prompt that resumed its turn,
    // and one after it.
    let (cut_off, resume, later) = (6, 7, 37);
    let mut rows = Vec::new();
    for (old, mut row) in chat(shape, 10).into_iter().enumerate() {
        // The files can't hold a reply with its calls' results inside yet, so only the turns
        // still in use have calls.
        if old < 32 && row["type"] == "assistant" {
            row["content"] = json!([{"type":"text","text":format!("Reply {old}.")}]);
        }
        if old == 6 {
            rows.push(
                json!({"type":"assistant","time":{"created":1_055},"content":[
                {"type":"text","text":"A reply the restart cut off."}]}),
            );
            rows.push(json!({"type":"user","time":{"created":1_056},"text":"Resume the turn."}));
        }
        if old == 35 {
            rows.push(
                json!({"type":"assistant","time":{"created":1_345},"content":[
                {"type":"text","text":"Another reply the restart cut off."}]}),
            );
        }
        let own = |n: usize| format!("\"call_{n}\"");
        rows.push(
            serde_json::from_str(&row.to_string().replace(&own(old), &own(rows.len()))).unwrap(),
        );
    }
    for (n, row) in rows.iter_mut().enumerate() {
        row["id"] = json!(mid(n));
    }
    let mut source = source_rig(shape, rows).await;
    source.runner.set_resume_after_restart(true);
    source.mc.unrecorded.store(false, Ordering::Relaxed);
    source
        .mc
        .provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES.into());
    source.leave_behind([cut_off, resume, later].map(mid));
    // One entry of the runner's own on each side of the border too: a send that rode the
    // result of a call.
    source.index_with(&[(2, "runner"), (36, "runner")]);
    let (system, tools) = surface();
    source.set_up(&system, &tools).await;
    source.hand_over(9).await;
    source.step(&system, &tools).await;
    make_movable(&source);
    let folder = tempfile::tempdir().unwrap();
    let part = source.seal(folder.path()).await;
    let border = part.through.clone();

    let numbered = served(&source, 0).await;
    let expected: Vec<_> = (0..source.next()).map(|n| (n as u64 + 1, mid(n))).collect();
    assert_eq!(numbered, expected);
    let at = border.ordinal as usize;
    assert_eq!(numbered[at - 1], (border.ordinal, border.mid.clone()));
    assert!(at > resume + 1 && at < 36, "{border:?}");
    let session = source.runner.session(&source.key).unwrap().unwrap();
    for (ordinal, mid) in [&numbered[at - 1], numbered.last().unwrap()] {
        let indexed = source
            .runner
            .store
            .read(&source.key, |tx| tx.entry_ordinal(&session.lineage, mid))
            .unwrap();
        assert_ne!(indexed, Some(*ordinal), "the index numbers {mid} the same");
    }

    for direction in [Direction::ToClaude, Direction::ToAntigravity] {
        let output = moved(&source, direction, Some(&border)).await.unwrap();
        let list = output.sealed.as_ref().unwrap();
        assert_eq!(
            (list.sealed_through.ordinal, &list.sealed_through.mid),
            (border.ordinal, &border.mid)
        );
        assert_eq!(
            (list.source_newest.ordinal, &list.source_newest.mid),
            (numbered.last().unwrap().0, &numbered.last().unwrap().1)
        );
        let mut named: Vec<(u64, String)> = list
            .messages
            .iter()
            .flat_map(|row| row.source.iter().flatten())
            .map(|source| (source.ordinal, source.mid.clone()))
            .collect();
        named.dedup();
        // The leftover after the border is among them, although no row was made from it.
        assert_eq!(named, numbered[at..], "{}", direction.target());
        if direction == Direction::ToAntigravity {
            continue;
        }

        let rig = destination(direction, &output, &border, FirstCut::Marker).await;
        rig.take_sealed(folder.path(), &part);
        let own: Vec<_> = list
            .messages
            .iter()
            .map(|row| (row.entry.ordinal, row.entry.mid.clone()))
            .collect();
        assert_eq!(own[0].0, border.ordinal + 1);
        let expected: Vec<_> = numbered[..at].iter().chain(&own).cloned().collect();
        assert_eq!(served(&rig, 0).await, expected);
        let by_id = entries(&rig, json!({"by":"mids","mids":[border.mid]}))
            .await
            .unwrap();
        assert_eq!(by_id["entries"][0]["ordinal"], border.ordinal, "{by_id}");
    }
}

/// Claude Code makes one message of user messages in a row whenever it sends them. The chat
/// keeps each of them with its own number, before and after Claude Code's own first request.
#[tokio::test]
async fn harness_move_prompts_in_a_row_stay_apart_when_claude_code_sends_them_as_one() {
    let (source, border) = rich_source(Shape::Opencode2).await;
    // The marker stands between two prompts, and then after both.
    for covered in [1, 2] {
        apply_at_source(
            &source,
            &crate::runner::compaction::rig::mid(border.ordinal as usize + covered - 1),
        );
        let output = moved(&source, Direction::ToClaude, Some(&border))
            .await
            .unwrap();
        let list = output.sealed.as_ref().unwrap();
        let mids: Vec<_> = list.messages.iter().map(|row| &row.entry.mid).collect();
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&output.bytes).unwrap();
        let mut journal = Journal::new(file.path());
        journal.refresh().unwrap();
        let read = |journal: &Journal| -> Vec<(String, String)> {
            let rows = journal.transcript(true, None).unwrap().unwrap();
            rows.iter()
                .filter(|row| row["type"] != "compaction")
                .map(|row| {
                    (
                        row["id"].as_str().unwrap().into(),
                        row["message"].to_string(),
                    )
                })
                .collect()
        };
        let moved = read(&journal);
        assert_eq!(moved.iter().map(|(mid, _)| mid).collect::<Vec<_>>(), mids);
        let lines: Vec<Value> = String::from_utf8(output.bytes.clone())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let held: Vec<_> = lines
            .iter()
            .filter(|line| line["type"] == "user" && line["movedPieces"].is_array())
            .map(|line| line["movedPieces"].clone())
            .collect();
        // The two prompts share a row when no marker parts them. Behind the marker, two
        // results share one with the prompt after them.
        assert_eq!(held, vec![json!([2, 1]); covered], "covered={covered}");

        // Claude Code's first request names the messages as it sends them, and its new prompt.
        let staged = lines
            .iter()
            .rfind(|line| line["type"] == "api-request")
            .unwrap();
        let prompt = json!({"role":"user","content":"What now?"});
        let hash = crate::claude_code::journal::message_hash(&prompt);
        let mut sent: Vec<String> = serde_json::from_value(staged["tail"].clone()).unwrap();
        sent.push(hash.clone());
        let session = &staged["sessionId"];
        for line in [
            json!({"type":"user","uuid":"11111111-2222-4333-8444-555555555555","parentUuid":null,
                "sessionId":session,"isSidechain":false,"message":prompt}),
            json!({"type":"api-request","id":"66666666-7777-4888-8999-000000000000",
                "sessionId":session,"querySource":"repl_main_thread","base":null,"keep":0,
                "tail":sent,"timestamp":"2026-12-23T10:00:00.000Z"}),
        ] {
            writeln!(file, "{line}").unwrap();
        }
        journal.refresh().unwrap();
        let after = read(&journal);
        assert_eq!(after[..moved.len()], moved[..], "covered={covered}");
        assert_eq!(after.len(), moved.len() + 1, "covered={covered}");
        assert_eq!(
            after.last().unwrap().0,
            format!("{hash}.m00000000000000000000000000000007"),
            "covered={covered}"
        );

        // The step before the request learns where to take each message apart.
        let pieces = journal.moved_pieces(&sent);
        let named: Vec<_> = pieces.iter().flatten().collect();
        assert_eq!(named, [&vec![2, 1]], "covered={covered}");
        let known = journal.known(true, &sent).unwrap();
        assert!(known.iter().all(Option::is_some), "covered={covered}");
        let first: Vec<_> = known.iter().flatten().map(|known| known.ordinal).collect();
        let holds = |pieces: &Option<Vec<usize>>| pieces.as_ref().map_or(1, Vec::len);
        let mut next = after.len() + 1 - pieces.iter().map(holds).sum::<usize>();
        let numbers: Vec<_> = pieces
            .iter()
            .map(|pieces| {
                let number = next as u64;
                next += holds(pieces);
                number
            })
            .collect();
        assert_eq!(first, numbers, "covered={covered}");
    }
}
