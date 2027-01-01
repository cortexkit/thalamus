use super::super::{
    compaction::rig::{mid, Rig, Shape, WindowHost},
    host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI},
    stand_in::{fixture, owner, Fixture},
    store::{
        entries::{EntryInput, SourceCheckpoint},
        harness_content::{self, HarnessContent},
    },
    test_providers::{attach_to_runner, Mc},
    Binding,
};
use super::*;
use crate::RunnerAssembly;
use cortexkit_role_compaction::read::{Detail, ReadRequest, Select};
use cortexkit_role_compaction::{
    part::{body_digest, Part, PartBody, ToolPart, ToolStatus},
    read::{entry_digest, Role},
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use thalamus_harness_archive::SealedThrough as Border;

mod notes;
mod part_names;
mod samples;
mod speakers;

pub(in crate::runner) const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

struct Journal(&'static str, Arc<WindowHost>, Arc<AtomicUsize>);

impl HarnessContent for Journal {
    fn profile(&self) -> &'static str {
        crate::compaction::serializer_profile(self.0).unwrap()
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        self.2.fetch_add(1, Ordering::Relaxed);
        Ok(self
            .1
            .rows
            .lock()
            .unwrap()
            .iter()
            .filter_map(|row| {
                let id = row["id"].as_str()?;
                mids.contains(&id).then(|| (id.to_owned(), row.clone()))
            })
            .collect())
    }

    fn host_parts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>, String> {
        Ok((self.0 == CLAUDE_CODE && mids.contains(&"msg_00000000"))
            .then(|| {
                (
                    mid(0),
                    vec![cortexkit_role_llm_runner::read::HostPart::new("0")],
                )
            })
            .into_iter()
            .collect())
    }

    fn entry_facts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, crate::bridge::shim_v4::StepFacts>, String> {
        if self.0 != CLAUDE_CODE {
            return Ok(HashMap::new());
        }
        let rows = self.messages(mids)?;
        Ok(rows
            .into_iter()
            .filter_map(|(mid, row)| {
                let mut blocks = row["message"]["content"].as_array()?.iter();
                let call = blocks.find(|block| block["type"] == "tool_use");
                let call = call.and_then(|call| {
                    if call["name"] == "denied" {
                        return Some(json!({"call_id":call["id"],"started_at_ms":1010,
                            "permission_decision":{"decision":"deny"}}));
                    }
                    // What Claude Code's hooks reported, which a test puts beside the message.
                    let started = row["reported_start"].as_u64()?;
                    Some(json!({"call_id":call["id"],"started_at_ms":started}))
                });
                let mut facts = json!({"mid":mid});
                if let Some(call) = &call {
                    facts["tool_calls"] = json!([call]);
                }
                // Claude Code's own rows name the model of each reply.
                if let Some(model) = row["model"].as_str() {
                    facts["provider"] = json!("anthropic");
                    facts["model"] = json!(model);
                } else if call.is_none() {
                    return None;
                }
                Some((mid, serde_json::from_value(facts).unwrap()))
            })
            .collect())
    }
}

pub(in crate::runner) struct Chat {
    pub runner: Arc<Runner>,
    pub host: Arc<WindowHost>,
    binding: Binding,
    pub reference: String,
    /// How often the harness's own store was opened for messages.
    reads: Arc<AtomicUsize>,
    _fixture: Fixture,
}

impl Chat {
    pub(in crate::runner) async fn new(harness: &'static str, rows: Vec<Value>) -> Self {
        Self::after(harness, rows, None).await
    }

    /// A chat that came from another harness, so that its own messages start after `border`.
    pub(in crate::runner) async fn after(
        harness: &'static str,
        rows: Vec<Value>,
        border: Option<Border>,
    ) -> Self {
        let fixture = fixture();
        let mut binding = owner();
        fixture
            .call(
                &binding,
                "session.send",
                json!({
                    "prompt":"sample", "send_id":"fixture-send",
                    "model":{"provider":"anthropic","model":"claude-opus-5"}
                }),
            )
            .await
            .unwrap();
        let mut session = fixture
            .runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .unwrap();
        binding.identity.harness = harness.into();
        binding.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        binding.role_versions = Some(BTreeMap::from([("compaction-runner".into(), "v1".into())]));
        let reference = binding.session_ref().unwrap();
        session.harness = harness.into();
        session.key = "closed-fixture".into();
        session.incarnation = "inc_fixture".into();
        session.lineage_generation = 100;
        session.lineage = crate::runner::lineage::lineage_id(&reference, 100);
        session.launch.session_ref = reference.clone();
        session.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "sample".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        let host = Arc::new(WindowHost::default());
        host.serves_bodies
            .store(harness == CLAUDE_CODE, Ordering::Relaxed);
        let clock = fixture.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            fixture.store.clone(),
            crate::high_water::test_handle(&fixture.store),
            fixture.ledger.clone(),
            [(
                harness.to_owned(),
                host.clone() as Arc<dyn super::super::host::Host>,
            )]
            .into(),
            None,
            Arc::new(move || clock.load(Ordering::SeqCst)),
        )
        .unwrap();
        let mc = Arc::new(Mc::default());
        mc.unrecorded.store(true, Ordering::Relaxed);
        attach_to_runner(&runner, &fixture.store, &mc);
        let reads = Arc::new(AtomicUsize::new(0));
        runner.store.install_test_reader(
            &reference,
            Arc::new(Journal(harness, host.clone(), reads.clone())),
        );
        if let Some(border) = border {
            let sessions = &runner.compaction().unwrap().sessions;
            let store = sessions.store_for_test();
            let mut stored = store.load(&reference).unwrap();
            let views = Arc::make_mut(&mut stored.views);
            views.import_tag_floor = Some(border.tag_checkpoint);
            views.border = Some(border);
            store.put(&reference, &stored).unwrap();
        }
        runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1_000_000)?;
                tx.create_lineage(&session.lineage)
            })
            .unwrap();
        let chat = Self {
            runner,
            host,
            binding,
            reference,
            reads,
            _fixture: fixture,
        };
        chat.add(harness, rows);
        chat
    }

    /// Store `rows` at the harness and in the runner's index.
    pub(in crate::runner) fn add(&self, harness: &str, rows: Vec<Value>) {
        let session = self.runner.session(&self.reference).unwrap().unwrap();
        let profile = crate::compaction::serializer_profile(harness).unwrap();
        let indexed: Vec<_> = rows
            .iter()
            .filter(|row| {
                !matches!(
                    row["type"].as_str(),
                    Some("compaction" | "compaction_marker")
                )
            })
            .map(|row| {
                let content = if harness == CLAUDE_CODE {
                    &row["message"]
                } else {
                    row
                };
                let kept =
                    harness_content::served_message(profile, session.replies().newest(), content)
                        .unwrap();
                let seal = harness_content::entry_digest(&kept);
                let role = match harness {
                    PI => row["message"]["role"].as_str().unwrap(),
                    OPENCODE2 => row["type"].as_str().unwrap(),
                    ANTIGRAVITY if row["role"] == "model" => "assistant",
                    ANTIGRAVITY if row["kind"] == "tool" => "tool",
                    _ => row["role"].as_str().unwrap(),
                };
                (row["id"].as_str().unwrap(), kept.to_string(), seal, role)
            })
            .collect();
        let before = self.host.rows.lock().unwrap().len();
        self.runner
            .store
            .write(&self.reference, |tx| {
                let inputs: Vec<_> = indexed
                    .iter()
                    .enumerate()
                    .map(|(i, (mid, raw, seal, role))| EntryInput {
                        mid,
                        raw,
                        written_at: (before + i) as u64 + 1_000,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: seal,
                        entry_digest: seal,
                        run_id: (*role == "assistant").then_some("fixture-run"),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    })
                    .collect();
                tx.append_entries_as(
                    profile,
                    &session.lineage,
                    &inputs,
                    SourceCheckpoint::default(),
                )
            })
            .unwrap();
        self.host.rows.lock().unwrap().extend(rows);
    }

    /// The session's own entries. One with a border is asked for what follows it: these
    /// chats have no sealed files that hold the rest.
    pub(in crate::runner) async fn entries(&self) -> Vec<Entry> {
        let before = self.runner.messages_before(&self.reference).unwrap();
        let request = ReadRequest::new(
            Select::After {
                after_ordinal: (before > 0).then_some(before),
                limit: None,
            },
            Detail::Full,
        );
        let page = self
            .runner
            .compaction_serve(
                &self.binding,
                "session.entries",
                serde_json::to_value(request).unwrap(),
            )
            .await
            .unwrap();
        serde_json::from_value(page["entries"].clone()).unwrap()
    }

    async fn read(&self, harness: &str, limit: usize) -> Value {
        let mut request = json!({"from_ordinal": 1, "limit": limit, "include_display_facts": true, "include_rich_ui": true});
        if super::super::reply_method::enabled(harness) {
            request["include_reply_method"] = json!(true);
        }
        // The fixture seeds and freezes the index. Use the same read handler without
        // asking the stand-in to ingest or reconcile its already indexed transcript.
        let raw = super::super::recovery_reads::LOCAL_BODIES
            .scope((), self.runner.read(&self.binding, &request))
            .await
            .unwrap_or_else(|error| panic!("{harness} native read: {error:?}"));
        serde_json::from_str(&raw).unwrap()
    }

    fn sample_facts(&self, harness: &str) {
        let session = self.runner.session(&self.reference).unwrap().unwrap();
        let notice_mid = if harness == ANTIGRAVITY {
            "step-8"
        } else {
            "fixture-notice"
        };
        self._fixture
            .store
            .with_conn(|conn| {
                let receipt =
                    json!({"state":{"state":"landed"},"host_metadata":{"message_id":notice_mid}});
                conn.execute(
                "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id)
                 VALUES ('fixture-notice-delivery',?1,'landed',?2,'sample','fixture-notice-send')",
                rusqlite::params![self.reference, receipt.to_string()],
            ).map(drop)
            })
            .unwrap();
        self.runner.store.write(&self.reference, |tx| {
            let run: super::super::RunRecord = serde_json::from_value(json!({
                "run_id":"fixture-run", "lineage":session.lineage, "send_id":"fixture-send",
                "state":"completed", "started_at":1000, "ended_at":1200, "start_message":mid(0),
                "rich_ui":(harness != ANTIGRAVITY).then(|| json!({"dialect":"1.0","catalog_digest":"a".repeat(64)})),
                "reply_method":"say"
            })).unwrap();
            tx.put_run("fixture-run", &run)?;
            tx.put_send("fixture-notice-send", &json!({
                "send_id":"fixture-notice-send", "lineage":session.lineage, "fields":{},
                "delivery":"prompt", "run_id":"fixture-run", "delivery_id":"fixture-notice-delivery",
                "state":"accepted", "first":false, "accepted_at":1200,
                "ordered":{"modes":[],"sender":"fixture-module"},
                "marks":(harness != ANTIGRAVITY).then(|| json!({
                    "notice":true,"keep":true,"speaks_for":{"agent_id":"fixture-speaker","name":"Example"}
                }))
            }))?;
            if harness != ANTIGRAVITY {
                let call_key = match harness {
                    CLAUDE_CODE => format!("{}/toolu_1", mid(1)),
                    OPENCODE2 => format!("{}/call_1", mid(1)),
                    _ => "call_1".into(),
                };
                tx.put_send("fixture-ride", &json!({
                    "send_id":"fixture-ride", "lineage":session.lineage, "fields":{},
                    "delivery":"tool_result", "run_id":"fixture-run", "delivery_id":"fixture-ride-delivery",
                    "state":"accepted", "first":false, "accepted_at":1005,
                    "ordered":{"modes":["tool_result"], "sender":"fixture-module", "landed_as":"tool_result",
                        "tool_result":{"mid":mid(1), "part":2, "call_key":call_key, "rendered":"A riding notice",
                            "entry_mid":"fixture-ride-shadow", "entry":"{}", "at":1005,"forms":["tool_result"]}}
                }))?;
            }
            Ok(())
        }).unwrap();
    }
}

fn sample_rows(harness: &str) -> Vec<Value> {
    let image = json!({"type":"image","data":PNG,"mimeType":"image/png"});
    let claude_image =
        json!({"type":"image","source":{"type":"base64","data":PNG,"media_type":"image/png"}});
    let oc_image =
        json!({"mime":"image/png","data":PNG,"name":"fixture.png","source":{"type":"inline"}});
    if harness == ANTIGRAVITY {
        let step = |at, role: &str, kind: &str, parts: Value| {
            json!({
                "id":format!("step-{at}"),"role":role,"kind":kind,"status":3,
                "stepDigest":format!("fixture-{at}"),"createdAt":500 + at,"finishedAt":501 + at,"parts":parts
            })
        };
        let call = |id: &str| json!({"functionCall":{"id":id,"name":"mcp_thalamus_echo","args":{"test":true}}});
        let response = |id: &str, output| json!([{"functionResponse":{"id":id,"name":"mcp_thalamus_echo","response":output}}]);
        return vec![
            step(
                0,
                "user",
                "prompt",
                json!([{"text":"A fixture question"},{"inlineData":{"mimeType":"image/png","data":PNG}}]),
            ),
            step(
                1,
                "model",
                "model",
                json!([{"text":"Checking","thought":true}, call("ok"), call("json"), call("denied")]),
            ),
            step(
                2,
                "user",
                "tool",
                response("json", json!({"output":"{\"ok\":true}"})),
            ),
            step(
                3,
                "user",
                "tool",
                response("ok", json!({"output":"fixture output"})),
            ),
            step(
                4,
                "user",
                "tool",
                response("denied", json!({"error":"fixture denied"})),
            ),
            step(
                5,
                "system",
                "checkpoint",
                json!([{"text":"fixture summary"}]),
            ),
            step(6, "user", "prompt", json!([{"text":"fixture follow-up"}])),
            step(7, "model", "model", json!([call("unanswered")])),
        ];
    }
    let shape = match harness {
        OPENCODE2 => Shape::Opencode2,
        PI => Shape::Pi,
        _ => Shape::ClaudeCode,
    };
    let mut rows = shape.prompt(0, 1000);
    match harness {
        OPENCODE2 => {
            rows[0]["text"] = json!("A fixture question");
            rows[0]["files"] = json!([oc_image]);
        }
        PI => {
            rows[0]["message"]["content"] =
                json!([{"type":"text","text":"A fixture question"},image])
        }
        _ => {
            rows[0]["message"]["content"] =
                json!([{"type":"text","text":"A fixture question"},claude_image])
        }
    }
    for (name, output, error) in [
        ("echo", "fixture output", false),
        ("structured", "{\"ok\":true}", false),
        ("photo", "fixture photo", false),
        ("failed", "fixture failed", true),
        ("denied", "fixture denied", true),
        ("say", "fixture reply shown", false),
        ("unanswered", "", false),
    ] {
        let at = rows.len();
        let mut step = shape.step(at, 1000 + at as u64);
        match harness {
            OPENCODE2 => {
                step[0]["content"][0]["text"] = json!("Checking");
                step[0]["content"][1]["text"] =
                    json!("## Fixture reply\n\nThe sample **check** passed.");
                let tool = &mut step[0]["content"][2];
                tool["name"] = json!(name);
                tool["state"]["input"] = json!({"sample":true});
                tool["state"]["content"] = if name == "photo" {
                    json!([{"type":"text","text":output},{"type":"image","mime":"image/png","data":PNG}])
                } else {
                    json!([{"type":"text","text":output}])
                };
                if error {
                    tool["state"]["status"] = json!("error");
                    tool["state"]["content"] = json!([]);
                    tool["state"]["error"] = json!({"message":output});
                }
                if name == "unanswered" {
                    tool["state"]["status"] = json!("running");
                    tool["state"]["content"] = json!([]);
                }
            }
            PI | CLAUDE_CODE => {
                let assistant = &mut step[0]["message"]["content"];
                assistant[0]["thinking"] = json!("Checking");
                assistant[1]["text"] = json!("## Fixture reply\n\nThe sample **check** passed.");
                assistant[2]["name"] = json!(name);
                assistant[2][if harness == PI { "arguments" } else { "input" }] =
                    json!({"sample":true});
                let user = &mut step[1]["message"];
                let mut blocks = vec![json!({"type":"text","text":output})];
                if name == "photo" {
                    blocks.push(if harness == PI {
                        image.clone()
                    } else {
                        claude_image.clone()
                    });
                }
                if harness == PI {
                    user["content"] = json!(blocks);
                    user["isError"] = json!(error);
                } else {
                    user["content"][0]["content"] = json!(blocks);
                    user["content"][0]["is_error"] = json!(error);
                    if name == "photo" {
                        user["content"].as_array_mut().unwrap().insert(
                            0,
                            json!({"type":"text","text":"A carrying message with text"}),
                        );
                    }
                }
                if name == "unanswered" {
                    step.pop();
                }
            }
            _ => unreachable!(),
        }
        rows.extend(step);
        if name == "photo" {
            rows.push(json!({"id":mid(rows.len()),"type":"compaction", "time":{"created":1010}}));
        }
    }
    if harness == OPENCODE2 {
        rows.push(json!({"id":mid(rows.len()), "type":"assistant", "time":{"created":1200,"completed":1201},
            "content":[{"type":"tool","id":"fixture-search","name":"web_search","executed":true,
                "state":{"status":"completed","input":{"query":"fixture example"},"content":[{"type":"text","text":"fixture result"}]}}]}));
    }
    rows
}

fn record(harness: &str, native: &Value, messages: &[ClosedMessage]) {
    let Some(destination) = std::env::var_os("THALAMUS_CLOSED_SAMPLE_DIR") else {
        return;
    };
    let closed: Vec<_> = messages.iter().map(|message| json!({
        "entry": &message.entry, "facts": &message.facts, "listed": message.listed,
        "tag_base": message.tag_base, "results_inline": message.results_inline,
        "results": result_places(&message.results), "digest":closed_message_digest(message).unwrap(),
        "media": message.media.iter().map(|medium| {
            use base64::Engine as _;
            json!({"part": medium.part, "attachment": medium.attachment, "mime": medium.mime,
                "data":base64::engine::general_purpose::STANDARD.encode(medium.bytes.read().unwrap().as_slice())})
        }).collect::<Vec<_>>(),
    })).collect();
    let doc = json!({"harness":harness,"native_pages":[native],"closed":closed});
    let path = std::path::PathBuf::from(destination).join(format!("{harness}.json"));
    std::fs::write(path, serde_json::to_string_pretty(&doc).unwrap() + "\n").unwrap();
}

/// A chat with everything that `harness` can put into a closed message, ending with a notice.
async fn full_chat(harness: &'static str) -> Chat {
    chat_of(harness, sample_rows(harness)).await
}

/// The chat with `rows`, a notice after them, and what the runner recorded about them.
async fn chat_of(harness: &'static str, mut rows: Vec<Value>) -> Chat {
    let notice = match harness {
        OPENCODE2 => {
            json!({"type":"user","time":{"created":1202},"text":"A notice from another module"})
        }
        PI => {
            json!({"type":"message","timestamp":"2026-01-01T00:00:02.000Z","message":{"role":"user","content":[{"type":"text","text":"A notice from another module"}]}})
        }
        CLAUDE_CODE => {
            json!({"type":"message","role":"user","time":{"created":1202},"message":{"role":"user","content":"A notice from another module"}})
        }
        _ => {
            json!({"id":"step-8","role":"user","kind":"prompt","status":3,"stepDigest":"fixture-8","createdAt":1202,
            "parts":[{"text":"A notice from another module"}]})
        }
    };
    let mut notice = notice;
    if harness != ANTIGRAVITY {
        notice["id"] = json!("fixture-notice");
    }
    rows.push(notice);
    let chat = Chat::new(harness, rows).await;
    chat.sample_facts(harness);
    chat
}

#[tokio::test]
async fn four_native_chats_round_trip_with_different_page_sizes() {
    for harness in [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY] {
        let chat = full_chat(harness).await;
        let mut entries = chat.entries().await;
        if harness == PI {
            // Pi tells the model `No result provided` for a call that nobody answered, and the
            // provider's entry has it. The chat holds no such result, so the closed message has
            // the call without one.
            let mut fillers = 0;
            for entry in &mut entries {
                for part in &mut entry.parts {
                    let PartBody::Tool(tool) = &part.body else {
                        continue;
                    };
                    let text = tool.output.as_ref().map(|output| output.as_str());
                    if text == Some("No result provided") {
                        fillers += 1;
                        part.body = PartBody::Tool(ToolPart::new(
                            &tool.call_id,
                            &tool.name,
                            tool.input.clone(),
                            ToolStatus::Running,
                        ));
                        part.digest = body_digest(part.seal.clone(), &part.body);
                        // Only a call with a result has a token count.
                        part.tokens = None;
                    }
                }
                entry.digest =
                    entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
            }
            assert_eq!(fillers, 1, "the chat's one call without a result");
        }
        let native = chat.read(harness, 100).await;
        let history = chat.runner.closed_history(&chat.reference).await.unwrap();
        let mut expected = Vec::new();
        for limit in [512, 1, 7] {
            let mut messages = Vec::new();
            let mut next = None;
            loop {
                let first = next.map_or(1, |b: ClosedBase| b.ordinal + 1);
                let page = chat
                    .runner
                    .closed_page(&history, first, limit, 10 << 20, next)
                    .await
                    .unwrap_or_else(|error| panic!("{harness} page from {first}: {error:?}"));
                next = page.next;
                assert!(page.messages.len() <= limit);
                assert!(page.left_out.is_empty());
                messages.extend(page.messages);
                if next.is_none() {
                    break;
                }
            }
            if limit == 512 {
                expected = messages;
            } else {
                assert_eq!(messages, expected, "{harness}, limit {limit}");
            }
        }
        assert_eq!(
            expected.iter().map(|m| &m.entry).collect::<Vec<_>>(),
            entries.iter().collect::<Vec<_>>(),
            "{harness}"
        );
        let rows = native["messages"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len());
        let mut base = 0;
        for message in &expected {
            let native = rows
                .iter()
                .find(|row| row["mid"] == message.entry.mid)
                .unwrap()
                .as_object()
                .unwrap();
            // Check the whole wire envelope, not selected field values. A newly served
            // member must be retained unchanged unless the explicit exclusion explains it.
            for (name, value) in native {
                if let Some((_, reason)) =
                    LEFT_OUT_FACTS.iter().find(|(excluded, _)| excluded == name)
                {
                    assert!(!reason.is_empty());
                    assert!(
                        !message.facts.contains_key(name),
                        "{name} on {}",
                        message.entry.mid
                    );
                } else {
                    // A sealed call always names its runner.
                    let mut value = value.clone();
                    for item in value.as_array_mut().into_iter().flatten() {
                        if item.get("call_key").is_some() || name == "tool_calls" {
                            item["call_carrier"] = json!("thalamus-harness");
                        }
                    }
                    assert_eq!(
                        message.facts.get(name),
                        Some(&value),
                        "{name} on {}",
                        message.entry.mid
                    );
                }
            }
            assert_eq!(
                message.facts.len()
                    + native
                        .keys()
                        .filter(|name| LEFT_OUT_FACTS.iter().any(|(excluded, _)| excluded == *name))
                        .count(),
                native.len()
            );
            assert_eq!(message.tag_base, Some(base));
            base = base.max(highest_tag(&message.entry));
        }
        assert_eq!(
            expected[0].media[0].bytes,
            crate::neutral::media::decode(PNG).unwrap().into()
        );
        assert!(expected.iter().any(|m| !m.results.is_empty()) || harness == OPENCODE2);
        assert_eq!(
            expected
                .iter()
                .any(|m| m.media.iter().any(|item| item.attachment.is_some())),
            harness != ANTIGRAVITY,
            "{harness} result photo"
        );
        if harness == CLAUDE_CODE {
            assert!(
                expected
                    .iter()
                    .any(|m| m.results.iter().any(|result| result.index == 1)),
                "the preceding text occupies a stored block"
            );
        }
        let notice = expected.last().unwrap();
        assert_eq!(
            notice.facts.get("sender"),
            Some(&json!("fixture-module")),
            "{harness}"
        );
        assert_eq!(
            notice.facts.get("keep").and_then(Value::as_bool),
            (harness != ANTIGRAVITY).then_some(true),
            "{harness}"
        );
        assert_eq!(
            expected.iter().any(|m| m.facts.contains_key("rich_ui")),
            harness != ANTIGRAVITY,
            "{harness}"
        );
        if super::super::reply_method::enabled(harness) {
            assert!(
                expected
                    .iter()
                    .any(|m| m.facts.get("reply_method") == Some(&json!("say"))),
                "{harness}"
            );
        }
        // This Antigravity chat has no note. The agent stores a note inside the tool's result,
        // which the test in `tests/notes.rs` checks on a chat made for it.
        if harness != ANTIGRAVITY {
            assert!(
                expected.iter().any(|m| m
                    .facts
                    .get("notices")
                    .is_some_and(|notes| notes[0]["send_id"] == "fixture-ride")),
                "{harness}"
            );
        }
        record(harness, &native, &expected);
    }
}

/// What the harness holds is what the sealed files give back, message for message.
#[tokio::test]
async fn four_native_chats_come_back_from_sealed_files() {
    use thalamus_harness_archive::{normalize, DeploymentKey, PartName, Store};
    for harness in [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY] {
        let chat = full_chat(harness).await;
        let history = chat.runner.closed_history(&chat.reference).await.unwrap();
        let page = chat
            .runner
            .closed_page(&history, 1, 512, 10 << 20, None)
            .await
            .unwrap();
        assert!(page.next.is_none(), "{harness}");
        let messages = page.messages;
        let folder = tempfile::tempdir().unwrap();
        let store = Store::open(folder.path(), DeploymentKey::new(1, &[3; 32]));
        let name = PartName {
            project_root: "closed-fixture".into(),
            harness: harness.into(),
            session: "whole".into(),
        };
        let mut writer = store.create_part(name, 1, 0).await.unwrap();
        let ids = messages.iter().map(|m| m.entry.mid.clone()).collect();
        writer.begin_step(ids).unwrap();
        writer
            .append_page(messages.clone())
            .await
            .unwrap_or_else(|error| panic!("{harness}: {error}"));
        let part = writer.seal(1).await.unwrap();
        drop(writer);
        let reader = store.open_reader(&part).await.unwrap();
        let read = reader.page(1, 512).await.unwrap();
        assert_eq!(read.len(), messages.len(), "{harness}");
        for (read, native) in read.into_iter().zip(messages) {
            assert_eq!(read, normalize(native).unwrap(), "{harness}");
            for part in &read.entry.parts {
                let runs = matches!(&part.body, PartBody::Tool(tool)
                    if tool.status == ToolStatus::Running);
                assert!(!runs, "{harness}: a sealed call reads as unfinished");
            }
            let calls = read.facts.get("tool_calls").and_then(Value::as_array);
            for call in calls.into_iter().flatten() {
                assert!(call["call_carrier"].is_string(), "{harness}: {call}");
            }
        }
    }
}

#[tokio::test]
async fn a_late_page_reads_the_same_index_and_native_points_at_1k_and_100k() {
    let mut measurements = Vec::new();
    for len in [1_000, 100_000] {
        let rows = (0..len)
            .map(|at| {
                json!({
                    "id": mid(at), "type": "user", "time":{"created":at + 500}, "text":"sample"
                })
            })
            .collect();
        let chat = Chat::new(OPENCODE2, rows).await;
        let history = chat.runner.closed_history(&chat.reference).await.unwrap();
        assert_eq!(history.placement_probes(), 0);
        let before = chat.host.reads();
        super::super::store::entries::take_visits();
        let first = len as u64 - 17;
        let page = chat
            .runner
            .closed_page(&history, first, 7, 1 << 20, None)
            .await
            .unwrap();
        let after = chat.host.reads();
        let visits = super::super::store::entries::take_visits();
        assert_eq!(
            visits.body_rows, 7,
            "only the requested index rows are decoded"
        );
        assert_eq!(page.messages[0].tag_base, Some(first - 1));
        assert_eq!(page.messages[6].entry.ordinal, first + 6);
        assert_eq!(
            (after.0 - before.0, after.1 - before.1, after.2 - before.2),
            (0, 0, 7)
        );
        assert_eq!(
            page.work,
            ClosedWork {
                index_rows: 7,
                native_points: 7,
                tool_context_points: 0,
                tag_predecessor: true
            }
        );
        measurements.push(page.work);
    }
    assert_eq!(measurements[0], measurements[1]);
}

#[tokio::test]
async fn a_changed_native_body_refuses_the_named_message() {
    let rows = sample_rows(OPENCODE2);
    let chat = Chat::new(OPENCODE2, rows).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    chat.host.rows.lock().unwrap()[0]["text"] = json!("changed after indexing");
    let error = chat
        .runner
        .closed_page(&history, 1, 1, 1 << 20, None)
        .await
        .unwrap_err();
    assert_eq!(error.code, "closed_message_unavailable");
    assert!(error.message.contains("native message has changed"));
    assert_eq!(error.detail.unwrap(), json!({"ordinal":1,"mid":mid(0)}));
}

#[tokio::test]
async fn a_page_rechecks_history_after_an_unlocked_native_read() {
    for replace_incarnation in [false, true] {
        let chat = Chat::new(OPENCODE2, sample_rows(OPENCODE2)).await;
        let history = chat.runner.closed_history(&chat.reference).await.unwrap();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *chat.host.message_gate.lock().unwrap() = Some(gate.clone());
        let runner = chat.runner.clone();
        let task =
            tokio::spawn(async move { runner.closed_page(&history, 1, 1, 1 << 20, None).await });
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while chat.host.messages_in_flight.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            let _guard = chat.runner.lock(&chat.reference).await;
            let mut session = chat.runner.session(&chat.reference).unwrap().unwrap();
            if replace_incarnation {
                session.incarnation = "inc_replaced".into();
                chat.runner
                    .store
                    .write(&chat.reference, |tx| tx.put_session(&session, 1_000_000))
                    .unwrap();
            } else {
                assert!(chat
                    .runner
                    .store
                    .write(&chat.reference, |tx| tx.raise_history_version(1_000_000))
                    .unwrap());
            }
        })
        .await
        .expect("the host wait must not hold either writer or session lock");
        gate.add_permits(1);
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(error.code, "history_changed");
    }
}

#[tokio::test]
async fn a_missing_picture_and_an_opaque_search_are_refused_by_name() {
    let mut rows = sample_rows(OPENCODE2);
    rows[0]["files"][0].as_object_mut().unwrap().remove("data");
    rows[0]["files"][0]["source"] = json!({"type":"url", "uri":"https://invalid.example/photo"});
    let chat = Chat::new(OPENCODE2, rows).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let error = chat
        .runner
        .closed_page(&history, 1, 1, 1 << 20, None)
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["name"], "fixture.png");

    let mut rows = sample_rows(CLAUDE_CODE);
    rows[1]["message"]["content"].as_array_mut().unwrap().push(json!({
        "type":"server_tool_use","id":"fixture-search","name":"web_search","input":{"query":"fixture"}
    }));
    let chat = Chat::new(CLAUDE_CODE, rows).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let error = chat
        .runner
        .closed_page(&history, 2, 1, 1 << 20, None)
        .await
        .unwrap_err();
    assert!(error.message.contains("server_tool_use"));
    assert_eq!(error.detail.unwrap()["mid"], mid(1));
}

#[tokio::test]
async fn limits_and_a_supplied_tag_base_keep_whole_messages() {
    let chat = Chat::new(OPENCODE2, sample_rows(OPENCODE2)).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let first = chat
        .runner
        .closed_page(&history, 1, 1, 1 << 20, None)
        .await
        .unwrap();
    let size = message_size(&first.messages[0]).unwrap();
    let one = chat
        .runner
        .closed_page(&history, 1, 2, size, None)
        .await
        .unwrap();
    assert_eq!(one.messages, first.messages);
    assert_eq!(one.next, first.next);
    let next = chat
        .runner
        .closed_page(&history, 2, 1, 1 << 20, one.next)
        .await
        .unwrap();
    assert!(!next.work.tag_predecessor);
    assert_eq!(
        next.messages[0].tag_base,
        Some(highest_tag(&first.messages[0].entry))
    );
    assert!(chat
        .runner
        .closed_page(&history, 1, 2, size - 1, None)
        .await
        .is_err());
}

#[tokio::test]
async fn restart_leftovers_are_unlisted_and_runner_written_rows_are_named() {
    let rows = (0..5)
        .map(|at| {
            json!({
                "id":mid(at), "type":"user", "time":{"created":1000+at}, "text":"sample"
            })
        })
        .collect();
    let rig = Rig::new(Shape::Opencode2, rows).await;
    rig.rewrite(|session| {
        session.excluded_message_ids.insert(mid(2));
    });
    rig.index_with(&[(0, "runner")]);
    let mut omitted = Part::new(
        "text",
        PartBody::Text {
            text: "sample".into(),
        },
    );
    omitted.omitted = true;
    rig.runner
        .store
        .write(&rig.key, |tx| {
            crate::neutral::store::seed_omitted_parts(
                tx.tx,
                &rig.key,
                &[Entry::new(3, mid(2), Role::User, 1002, vec![omitted])],
            )
        })
        .unwrap();
    let before = rig.host.reads().2;
    let history = rig.runner.closed_history(&rig.key).await.unwrap();
    assert_eq!(history.placement_probes(), 1);
    assert_eq!(rig.host.reads().2 - before, 1);
    let first = rig
        .runner
        .closed_page(&history, 1, 2, 1 << 20, None)
        .await
        .unwrap();
    assert_eq!(first.left_out.len(), 1);
    assert_eq!(first.left_out[0].code, "runner_written");
    assert!(first.left_out[0].mid.starts_with("thalamus-send-"));
    let second = rig
        .runner
        .closed_page(&history, 3, 2, 1 << 20, first.next)
        .await
        .unwrap();
    assert!(second.left_out.is_empty());
    assert_eq!(second.messages[0].entry.mid, mid(2));
    assert_eq!(second.messages[0].entry.ordinal, 3);
    assert!(second.messages[0].facts.is_empty());
    assert!(!second.messages[0].listed);
    assert_eq!(second.messages[1].entry.mid, mid(3));
    assert!(second.messages[1].listed);
    assert_eq!(second.messages[0].tag_base, second.messages[1].tag_base);
    assert_eq!(
        rig.host.reads().2 - before,
        5,
        "the placement is reused by both pages"
    );
}

#[tokio::test]
async fn tag_base_uses_the_move_checkpoint_and_does_not_invent_skipped_numbers() {
    let rows = (0..4).map(|at| json!({
        "id":mid(at),"type":"user","time":{"created":1000+at},"text":if at == 2 { "" } else { "sample" }
    })).collect();
    let rig = Rig::new(Shape::Opencode2, rows).await;
    rig.index();
    let mut stored = rig.stored();
    Arc::make_mut(&mut stored.views).moved = Some(crate::neutral::views::Moved {
        through: mid(0),
        checkpoint: 20,
    });
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(
                &session.lineage,
                &[
                    (mid(0), Some((1, 1))),
                    (mid(1), Some((31, 31))),
                    (mid(2), None),
                    (mid(3), Some((45, 45))),
                ],
                true,
            )
        })
        .unwrap();
    let history = rig.runner.closed_history(&rig.key).await.unwrap();
    let from_cut = rig
        .runner
        .closed_page(&history, 2, 3, 1 << 20, None)
        .await
        .unwrap();
    assert_eq!(
        from_cut
            .messages
            .iter()
            .map(|m| m.tag_base.unwrap())
            .collect::<Vec<_>>(),
        [20, 31, 31]
    );
    let after_untagged = rig
        .runner
        .closed_page(&history, 4, 1, 1 << 20, None)
        .await
        .unwrap();
    assert_eq!(after_untagged.messages, from_cut.messages[2..]);

    Arc::make_mut(&mut stored.views)
        .moved
        .as_mut()
        .unwrap()
        .checkpoint = 2;
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(
                &session.lineage,
                &[
                    (mid(0), Some((20, 20))),
                    (mid(1), Some((3, 3))),
                    (mid(2), None),
                    (mid(3), Some((4, 4))),
                ],
                true,
            )
        })
        .unwrap();
    let history = rig.runner.closed_history(&rig.key).await.unwrap();
    let late = rig
        .runner
        .closed_page(&history, 4, 1, 1 << 20, None)
        .await
        .unwrap();
    assert_eq!(
        late.messages[0].tag_base,
        Some(3),
        "the chat went on above the checkpoint, below what the moved line counted"
    );
    let moved = rig.runner.closed_page(&history, 1, 1, 1 << 20, None);
    let moved = moved.await.unwrap().messages.remove(0).entry;
    assert!(moved.numbers_unknown, "another message has the number 20");

    // The first message after the cut has no number yet.
    Arc::make_mut(&mut stored.views)
        .moved
        .as_mut()
        .unwrap()
        .through = mid(1);
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(
                &session.lineage,
                &[
                    (mid(0), Some((1, 1))),
                    (mid(1), Some((20, 20))),
                    (mid(2), None),
                    (mid(3), Some((3, 3))),
                ],
                true,
            )
        })
        .unwrap();
    let history = rig.runner.closed_history(&rig.key).await.unwrap();
    let late = rig.runner.closed_page(&history, 4, 1, 1 << 20, None);
    assert_eq!(late.await.unwrap().messages[0].tag_base, Some(2));
}

#[test]
fn the_read_entry_shape_has_an_explicit_facts_policy() {
    use super::super::read::Entry as ReadEntry;
    // Keep this initializer exhaustive. A new read member must be considered here,
    // even if no synthetic chat has a reason to populate its optional value yet.
    let raw = serde_json::value::RawValue::from_string("{}".into()).unwrap();
    let joined = cortexkit_role_llm_runner::read::JoinedSend::new(0, 0, 1, "fixture-module");
    let wire = serde_json::to_value(ReadEntry {
        ordinal: 1,
        mid: "fixture",
        role: "user",
        time: &json!({"created":1}),
        written_at: 1,
        delivered_as: None,
        tool_calls: Vec::new(),
        run: None,
        rich_ui: None,
        reply_method: None,
        turn_end_word: None,
        client_message_id: Some("fixture-client".into()),
        sender: Some("fixture-module".into()),
        send_id: Some("fixture-send".into()),
        speaks_for: None,
        notice: true,
        keep: true,
        changed_by: vec!["fixture-module".into()],
        notices: Vec::new(),
        tool_times: Vec::new(),
        host_parts: Vec::new(),
        model_fallback: None,
        part_orders: Vec::new(),
        host_frame: None,
        host_frames: Vec::new(),
        joined_sends: vec![joined],
        live_id: Some("fixture-live".into()),
        runner_entry: None,
        completed_at: Some(2),
        created_at: Some(1),
        display_reasoning: vec![cortexkit_role_llm_runner::read::DisplayReasoning::new(
            "thought", 0, "Thought.",
        )],
        attribution: None,
        reply_model: None,
        reasoning_summaries: Vec::new(),
        file_names: Vec::new(),
        message: &raw,
        digest: Some("fixture-digest"),
        part_digests: Some(Vec::new()),
    })
    .unwrap();
    let row = wire.as_object().unwrap();
    let facts = read_facts(row.clone());
    for (name, reason) in LEFT_OUT_FACTS {
        assert!(row.contains_key(name), "stale omission: {name}");
        assert!(!reason.is_empty());
        assert!(!facts.contains_key(name));
    }
    for (name, value) in row {
        if !LEFT_OUT_FACTS.iter().any(|(excluded, _)| excluded == name) {
            assert_eq!(facts.get(name), Some(value), "unclassified member: {name}");
        }
    }
}

#[test]
fn digest_covers_the_message_envelope_and_media() {
    let message = NeutralMessage {
        entry: Entry::new(
            4,
            "fixture-answer",
            Role::User,
            12,
            vec![Part::new(
                "0",
                PartBody::Text {
                    text: "sample".into(),
                },
            )
            .with_tag(9)],
        ),
        left_out: Default::default(),
        tag_base: Some(7),
        facts: json!({"sender":"example-module", "extra":{"a":1, "b":2}})
            .as_object()
            .unwrap()
            .clone(),
        results: vec![ResultPlace {
            call: 3,
            call_id: "echo".into(),
            index: 1,
        }],
        results_inline: false,
        result_forms: vec![ResultForm {
            part: "0".into(),
            cut: Some(ResultCut::new(3, 400)),
            order: Vec::new(),
        }],
        media: vec![Medium {
            part: "0".into(),
            attachment: None,
            mime: "image/png".into(),
            bytes: vec![1, 2, 3].into(),
        }],
        signatures: Vec::new(),
        listed: true,
    };
    let original = closed_message_digest(&message).unwrap();
    let mut reordered = message.clone();
    reordered.facts =
        serde_json::from_str(r#"{"extra":{"b":2,"a":1},"sender":"example-module"}"#).unwrap();
    assert_eq!(closed_message_digest(&reordered).unwrap(), original);

    type Change = fn(&mut ClosedMessage);
    let mutations: &[(&str, Change)] = &[
        ("entry", |m| m.entry.parts[0].tag = Some(8)),
        ("left_out", |m| {
            m.left_out.insert("0".into());
        }),
        ("tag_base", |m| m.tag_base = Some(8)),
        ("facts", |m| {
            m.facts.remove("sender");
        }),
        ("result call", |m| m.results[0].call -= 1),
        ("result id", |m| m.results[0].call_id.push('2')),
        ("result position", |m| m.results[0].index += 1),
        ("results_inline", |m| m.results_inline = true),
        ("medium part", |m| m.media[0].part.push('2')),
        ("medium attachment", |m| {
            m.media[0].attachment = Some("1".into())
        }),
        ("medium mime", |m| m.media[0].mime = "image/gif".into()),
        ("medium bytes", |m| m.media[0].bytes = vec![9, 2, 3].into()),
        ("result_forms", |m| m.result_forms.clear()),
        ("listed", |m| m.listed = false),
    ];
    for (field, change) in mutations {
        let mut changed = message.clone();
        change(&mut changed);
        assert_ne!(
            closed_message_digest(&changed).unwrap(),
            original,
            "digest omitted {field}"
        );
    }
    let mut large = message.clone();
    large.tag_base = Some(1 << 53);
    let mut adjacent = large.clone();
    adjacent.tag_base = Some((1 << 53) + 1);
    assert_ne!(
        closed_message_digest(&large).unwrap(),
        closed_message_digest(&adjacent).unwrap()
    );
}

/// Opening Antigravity's database for each message costs far more than reading them.
#[tokio::test]
async fn a_page_reads_its_messages_together() {
    let prompt = |n: usize| {
        json!({"id":format!("step-{n}"),"kind":"prompt","role":"user","status":3,
            "parts":[{"text":format!("prompt {n}")}]})
    };
    let chat = Chat::new(ANTIGRAVITY, (0..150).map(prompt).collect()).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    for (limit, reads) in [(150, 3), (40, 1), (1, 1)] {
        chat.reads.store(0, Ordering::Relaxed);
        let page = chat
            .runner
            .closed_page(&history, 1, limit, 1 << 20, None)
            .await
            .unwrap();
        assert_eq!(page.messages.len(), limit);
        assert_eq!(
            chat.reads.load(Ordering::Relaxed),
            reads,
            "{limit} messages"
        );
    }

    // A message that the harness lost is named, also when it was read with others.
    chat.host.rows.lock().unwrap().remove(5);
    let refused = chat.runner.closed_page(&history, 1, 40, 1 << 20, None);
    let refused = refused.await.unwrap_err();
    assert_eq!(refused.detail.unwrap()["mid"], "step-5");
    let page = chat.runner.closed_page(&history, 1, 5, 1 << 20, None).await;
    assert_eq!(page.unwrap().messages.len(), 5);
}

/// Antigravity stores no text for a tool that answered nothing. The closed message and the
/// sealed file must still say that the call completed.
#[tokio::test]
async fn an_antigravity_call_answered_with_nothing_is_sealed_as_completed() {
    use thalamus_harness_archive::normalize;
    let step = |n: usize, role: &str, kind: &str, parts: Value| {
        json!({"id":format!("step-{n}"),"kind":kind,"role":role,"status":3,
            "stepDigest":format!("fixture-{n}"),"parts":parts})
    };
    let mut nothing = step(2, "user", "tool", json!([]));
    nothing["toolCallId"] = json!("quiet");
    nothing["toolName"] = json!("mcp_thalamus_echo");
    let chat = Chat::new(
        ANTIGRAVITY,
        vec![
            step(0, "user", "prompt", json!([{"text":"go"}])),
            step(
                1,
                "model",
                "model",
                json!([{"functionCall":{"id":"quiet","name":"mcp_thalamus_echo","args":{}}}]),
            ),
            nothing,
            step(3, "user", "prompt", json!([{"text":"go on"}])),
        ],
    )
    .await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let page = chat.runner.closed_page(&history, 1, 512, 1 << 20, None);
    let messages = page.await.unwrap().messages;
    assert_eq!(messages.len(), 4);
    for message in [messages[1].clone(), normalize(messages[1].clone()).unwrap()] {
        let PartBody::Tool(tool) = &message.entry.parts[0].body else {
            panic!("expected a tool part")
        };
        assert_eq!(tool.status, ToolStatus::Completed);
        assert_eq!(tool.output.as_ref().map(|output| output.as_str()), Some(""));
    }

    // In a package, the step that stored the empty answer is the answer's place.
    let page = chat.runner.in_use_page(&history, 1, 512, 1 << 20, None);
    let messages = page.await.unwrap().messages;
    let places: Vec<_> = messages[1].later.iter().collect();
    let [place] = places[..] else {
        panic!("one place expected")
    };
    assert_eq!(
        (place.part.as_str(), place.call_id.as_str()),
        ("quiet", "quiet")
    );
    assert_eq!((place.ordinal, place.index, place.slot), (3, 0, 0));
}

/// Antigravity keeps each answer to a reply's calls in a step of its own. An empty one among them
/// is an answer like the others. Without its place none of the chat's messages after it could be
/// sealed, and the chat could never go on in another coding program.
#[tokio::test]
async fn an_empty_answer_among_others_has_its_place_in_the_sealed_file() {
    let step = |n: usize, role: &str, kind: &str, parts: Value| {
        json!({"id":format!("step-{n}"),"kind":kind,"role":role,"status":3,
            "stepDigest":format!("fixture-{n}"),"parts":parts})
    };
    let calls = ["first", "quiet", "last"];
    let called =
        calls.map(|id| json!({"functionCall":{"id":id,"name":"mcp_thalamus_echo","args":{}}}));
    let answered = |n: usize, id: &str, parts: Value| {
        let mut row = step(n, "user", "tool", parts);
        row["toolCallId"] = json!(id);
        row["toolName"] = json!("mcp_thalamus_echo");
        row
    };
    let answer = |id: &str| {
        json!([{"functionResponse":{"id":id,"name":"mcp_thalamus_echo",
            "response":{"output":format!("{id} answer")}}}])
    };
    let rows = vec![
        step(0, "user", "prompt", json!([{"text":"go"}])),
        step(1, "model", "model", json!(called)),
        answered(2, "first", answer("first")),
        answered(3, "quiet", json!([])),
        answered(4, "last", answer("last")),
        step(5, "user", "prompt", json!([{"text":"go on"}])),
    ];
    let chat = Chat::new(ANTIGRAVITY, rows).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let page = chat.runner.closed_page(&history, 1, 512, 1 << 20, None);
    let messages = page.await.unwrap().messages;
    let places: Vec<_> = messages
        .iter()
        .map(|message| {
            let places = message.results.iter();
            let places = places.map(|place| (place.call, place.call_id.as_str(), place.index));
            places.collect::<Vec<_>>()
        })
        .collect();
    let at = |id| vec![(2, id, 0)];
    assert_eq!(
        places,
        [vec![], vec![], at("first"), at("quiet"), at("last"), vec![]]
    );
    let outputs = messages[1].entry.parts.iter().map(|part| match &part.body {
        PartBody::Tool(tool) => tool
            .output
            .as_ref()
            .map(|output| output.as_str().to_owned()),
        _ => panic!("expected a tool part"),
    });
    let outputs: Vec<_> = outputs.map(Option::unwrap).collect();
    assert_eq!(outputs, ["first answer", "", "last answer"]);
    let data = tempfile::tempdir().unwrap();
    let part = samples::seal(data.path(), ANTIGRAVITY, &messages).await;
    assert_eq!(part.through.ordinal, 6);
}

/// The provider's connection broke while a reply was writing a call, so OpenCode leaves the call
/// out of every later request. The chat is sealed after a start, before its first step told what
/// the compaction provider can read.
#[tokio::test]
async fn a_reply_that_broke_off_is_sealed_whole_before_the_provider_is_set_up() {
    let broke = json!({"type":"provider.transport","message":"broke off"});
    let rows = vec![
        json!({"id":mid(0),"type":"user","time":{"created":1},"text":"sample"}),
        json!({"id":mid(1),"type":"assistant","time":{"created":2,"completed":3},
            "finish":"error","error":broke,"content":[
                {"type":"text","text":"I start with"},
                {"type":"tool","id":"call_broken","name":"patch","executed":false,
                    "time":{"created":2,"completed":3},
                    "state":{"status":"error","input":{},"error":broke}}]}),
        json!({"id":mid(2),"type":"user","time":{"created":4},"text":"sample"}),
    ];
    let chat = Chat::new(OPENCODE2, rows).await;
    let mut entries = chat.entries().await;
    entries[1]
        .parts
        .iter_mut()
        .for_each(|part| part.omitted = true);
    let whole = entries[1].parts.clone();
    let lineage = chat
        .runner
        .session(&chat.reference)
        .unwrap()
        .unwrap()
        .lineage;
    chat.runner
        .store
        .write(&chat.reference, |tx| {
            crate::neutral::store::seed_omitted_parts(tx.tx, &chat.reference, &entries)?;
            // A part that is left out takes no number.
            let numbers = [
                (mid(0), Some((1, 1))),
                (mid(1), None),
                (mid(2), Some((2, 2))),
            ];
            tx.seed_message_numbers(&lineage, &numbers, true)
        })
        .unwrap();
    assert!(
        chat.entries().await[1].parts.is_empty(),
        "nothing is declared"
    );

    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let page = chat.runner.closed_page(&history, 1, 3, 1 << 20, None);
    let messages = page.await.unwrap().messages;
    let parts = messages[1].entry.parts.iter();
    let parts: Vec<_> = parts.map(|part| (&part.digest, part.omitted)).collect();
    let whole: Vec<_> = whole.iter().map(|part| (&part.digest, true)).collect();
    assert_eq!(parts, whole);
    // Writing reads each message back and compares it.
    let data = tempfile::tempdir().unwrap();
    let part = samples::seal(data.path(), OPENCODE2, &messages).await;
    assert_eq!(part.through.ordinal, 3);
}
