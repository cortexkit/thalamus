//! What a session's compaction provider reads from the runner about the session and its
//! own views: the harness Setup names for the sessions the provider creates for the
//! session's work (`child_harness`) with the rules it names beside it, and the module
//! `session.applied_view` names as having handed over the view it answers (`applied_by`).

use serde_json::{json, Value};

use super::rig::{surface, Rig, Shape};

/// The Setup the session's first step sent.
async fn first_setup(shape: Shape, hosted: &[Shape]) -> Value {
    let body = first_setup_body(shape, hosted, false).await;
    serde_json::from_slice::<Value>(&body).unwrap()["params"].clone()
}

async fn first_setup_body(shape: Shape, hosted: &[Shape], pi_starts: bool) -> Vec<u8> {
    let (system, tools) = surface();
    let mut rig =
        Rig::with_hosts_and_pi_starts(shape, shape.turns(0, 2, 1, 1_000), hosted, pi_starts).await;
    // The rig keeps no log of the provider's calls unless asked.
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig.step(&system, &tools).await;
    let mut setups = rig.mc.setup_bodies.lock().unwrap();
    assert_eq!(setups.len(), 1, "{setups:?}");
    setups.pop().unwrap()
}

#[tokio::test]
async fn pi_starting_sessions_does_not_change_setup_with_opencode2() {
    let hosts = [Shape::Pi, Shape::ClaudeCode, Shape::Opencode2];
    // Captured before Pi could start sessions. Check the actual outgoing bytes, not
    // the value after parsing and reserializing it.
    let pinned = concat!(
        r#"{"method":"compaction.setup","params":{"preset":"head","child_harness":"opencode2","model":{"provider":"anthropic","model":"claude-opus-5"},"view_anchor":true,"#,
        r#""limits":{"page":{"max_entries":512,"max_bytes":1048576}},"context_window":1000000,"output_reserve":32000,"#,
        r#""rules":{"signed_parts":"none","history_edit_cost":"suffix"},"detects":["model_change","effort_change","surface_change","over_limit"],"#,
        r#""newest":{"ordinal":6,"mid":"msg_00000005","digest":"4da7716e04117af964049e583e4fa86ae872c38bfb148feca1d39a2b5180a363"},"now":1000000}}"#,
    );
    let body = first_setup_body(Shape::Pi, &hosts, true).await;
    assert_eq!(std::str::from_utf8(&body).unwrap(), pinned);
}

#[tokio::test]
async fn pi_starting_sessions_falls_back_to_itself_only_when_no_other_host_can_start() {
    for (hosted, expected) in [
        (&[Shape::Pi, Shape::ClaudeCode][..], "claude-code"),
        (&[Shape::Pi][..], "pi"),
    ] {
        let body = first_setup_body(Shape::Pi, hosted, true).await;
        let setup: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(setup["params"]["child_harness"], expected, "{setup}");
    }
}

/// A Pi session's Setup names OpenCode 2 for its provider's child sessions, such as
/// summarizers: Pi's host runs only the sessions a Pi process attaches, so it can't create
/// one, and this module hosts OpenCode 2 beside it.
#[tokio::test]
async fn a_pi_sessions_setup_names_opencode2_for_its_providers_children() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi, Shape::ClaudeCode, Shape::Opencode2]).await;
    assert_eq!(setup["child_harness"], "opencode2", "{setup}");
}

/// Without OpenCode 2, a Pi session's children use another hosted host that can start
/// them from a send.
#[tokio::test]
async fn a_pi_sessions_setup_names_claude_code_when_no_opencode2_is_hosted() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi, Shape::ClaudeCode]).await;
    assert_eq!(setup["child_harness"], "claude-code", "{setup}");
}

/// A Pi-only runner names no child harness when no hosted host can start a session.
#[tokio::test]
async fn a_pi_only_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
}

#[tokio::test]
async fn pi_setup_declares_the_serving_models_catalog_rule() {
    use crate::runner::effort_catalog::{tests::Fusiform, Catalog};
    use std::sync::{atomic::Ordering, Arc};

    for (provider, id, fact, expected) in [
        ("openai", "gpt-6.2-sol", Some(true), "bound"),
        ("anthropic", "claude-opus-5", Some(false), "none"),
        ("anthropic", "claude-opus-5-5", Some(false), "none"),
        ("anthropic", "claude-opus-5-5", None, "bound"),
    ] {
        let shape = Shape::Pi;
        let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
        let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
        session.host_model = Some(crate::management::OpenModel {
            provider: provider.into(),
            id: id.into(),
        });
        rig.runner
            .store
            .write(&rig.key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let fusiform = Arc::new(Fusiform::default());
        *fusiform.preserved_reasoning.lock().unwrap() = fact;
        rig.runner
            .set_effort_catalog(Catalog::new(fusiform.clone()));
        #[cfg(feature = "test-support")]
        rig.runner
            .run_start_reconcile(
                &rig.key,
                None,
                None,
                crate::runner::plan_notes::RunStart::Host,
            )
            .await
            .unwrap();
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        let setups = rig.mc.setup_bodies.lock().unwrap();
        let setup: Value = serde_json::from_slice(&setups[0]).unwrap();
        assert_eq!(setup["params"]["model"]["model"], id);
        assert_eq!(
            setup["params"]["rules"]["signed_parts"], expected,
            "{setup}"
        );
        let calls = fusiform.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["arguments"]["provider_id"], provider);
        assert_eq!(calls[0]["arguments"]["model_id"], id);
    }
}

#[cfg(not(feature = "test-support"))]
#[tokio::test]
async fn media_limits_off_preserves_legacy_compaction_and_hook_bytes() {
    use crate::runner::effort_catalog::{tests::Fusiform, Catalog};
    use cortexkit_role_compaction::part::{FileMedia, Part, PartBody};
    use std::sync::{atomic::Ordering, Arc};

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
    let shape = Shape::Opencode2;
    let mut rows = shape.turns(0, 2, 1, 1_000);
    rows[0]["files"] = json!([{"mime":"image/png", "data":PNG, "source":{"type":"inline"}}]);
    let mid = rows[0]["id"].clone();
    let mut rig = Rig::new(shape, rows).await;
    rig.index();
    let fusiform = Arc::new(Fusiform::default());
    fusiform
        .media
        .lock()
        .unwrap()
        .insert("limit.images_per_request".into(), json!(0));
    rig.runner.set_effort_catalog(Catalog::new(fusiform));
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_MEDIA_LIMITS_PROVIDES.into());

    let mut surface_reply = json!({"managed":true});
    rig.runner
        .answer_media_limits_if_full(&rig.key, &mut surface_reply)
        .await;
    assert_eq!(surface_reply.to_string(), r#"{"managed":true}"#);
    assert!(rig.runner.request_media_limits(&rig.key).await.is_none());
    let mut ask = json!({"ask":"media_over_limit", "request_bytes":1000,
        "media_over":[{"limit":"count", "value":0, "actual":1}],
        "inventory":[{"mid":mid, "part":"media:0", "wire_bytes":130}]});
    rig.host.messages.store(0, Ordering::Relaxed);
    for phase in ["first", "fallback"] {
        ask["phase"] = json!(phase);
        let answer = rig.runner.answer_media_step_wire(&rig.key, &ask).await;
        assert_eq!(answer.to_string(), r#"{"refused":"invalid_request"}"#);
    }
    assert_eq!(rig.host.messages.load(Ordering::Relaxed), 0);
    assert_eq!(
        rig.runner
            .transcript_reads_from_start
            .load(Ordering::Relaxed),
        0
    );
    assert!(rig.mc.calls_to("compaction.ride").is_empty());

    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let setup = rig.mc.calls_to("compaction.setup").pop().unwrap();
    assert!(setup["params"]["rules"].get("media").is_none());
    assert_eq!(
        setup["params"]["detects"],
        json!([
            "model_change",
            "effort_change",
            "surface_change",
            "over_limit"
        ])
    );
    let record = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    assert!(record.get("serving_facts").is_none());
    assert!(record.get("media_size_boundary").is_none());
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .compaction_transcript(&rig.key, &session)
        .await
        .unwrap();
    let part = entries[0]
        .parts
        .iter()
        .find(|part| matches!(part.body, PartBody::File(_)))
        .unwrap();
    // The legacy OpenCode descriptor for a user file includes the decoded size,
    // but no dimensions.
    let legacy = Part::new(
        "file:0",
        PartBody::File(FileMedia::inline("image/png", Some(70))),
    );
    assert_eq!(
        serde_json::to_vec(part).unwrap(),
        serde_json::to_vec(&legacy).unwrap()
    );
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn media_setup_is_projected_and_a_held_media_ride_applies_its_view() {
    use crate::runner::effort_catalog::{tests::Fusiform, Catalog};
    use std::sync::{atomic::Ordering, Arc};

    let mut fixtures = serde_json::Map::new();
    for (shape, declared) in [
        (Shape::Pi, false),
        (Shape::Opencode2, true),
        (Shape::Pi, true),
        (Shape::ClaudeCode, true),
    ] {
        const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
        const GIF: &str = "R0lGODlhAQABAAAAACH5BAEKAAEALAAAAAABAAEAAAICTAEAOw==";
        let mut rows = shape.turns(0, 2, 1, 1_000);
        let prompt = &mut rows[0];
        let supplied = [("image/png", PNG), ("image/gif", GIF)];
        match shape {
            Shape::Opencode2 => {
                let repeated = json!({"mime":"image/png", "data":PNG, "name":"same.png",
                    "mention":{"text":"@same.png"}, "source":{"type":"inline"}});
                prompt["files"] = json!([
                    {"mime":"text/plain","data":"dGV4dA=="}, repeated, repeated,
                    {"mime":"image/gif","data":GIF,"source":{"type":"inline"}}
                ]);
            }
            Shape::Pi => {
                prompt["message"]["content"].as_array_mut().unwrap().extend(
                    supplied
                        .map(|(mime, data)| json!({"type":"image","mimeType":mime,"data":data})),
                );
            }
            Shape::ClaudeCode => {
                let text = prompt["message"]["content"].as_str().unwrap();
                let mut blocks = vec![json!({"type":"text","text":text})];
                blocks.extend(supplied.map(|(mime, data)| json!({"type":"image", "source":{"type":"base64","media_type":mime,"data":data}})));
                prompt["message"]["content"] = json!(blocks);
            }
        }
        let mid = prompt["id"].clone();
        let tool_mid = rows[1]["id"].clone();
        let call = match shape {
            Shape::Opencode2 => {
                rows[1]["content"][2]["state"]["content"].as_array_mut().unwrap().push(
                    json!({"type":"file","mime":"image/png","uri":"data:image/png;base64,dG9vbC1yZXN1bHQ="}));
                "call:call_1/1"
            }
            Shape::Pi => {
                rows[2]["message"]["content"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"type":"image","mimeType":"image/png","data":"dG9vbC1yZXN1bHQ="}));
                "call:call_1/1"
            }
            Shape::ClaudeCode => {
                rows[2]["message"]["content"][0]["content"].as_array_mut().unwrap().push(
                    json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"dG9vbC1yZXN1bHQ="}}));
                "call:toolu_1/1"
            }
        };
        let newest = rows.last().unwrap()["id"].clone();
        let mut rig = Rig::new(shape, rows).await;
        index_media_history(&rig);
        let fusiform = Arc::new(Fusiform::default());
        *fusiform.media.lock().unwrap() =
            json!({"limit.images_per_request": 0, "capability.image_formats":["png"]})
                .as_object()
                .unwrap()
                .clone();
        rig.runner.set_effort_catalog(Catalog::new(fusiform));
        rig.runner
            .run_start_reconcile(
                &rig.key,
                None,
                None,
                crate::runner::plan_notes::RunStart::Runner,
            )
            .await
            .unwrap();
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        if declared {
            rig.mc
                .provides
                .lock()
                .unwrap()
                .push(cortexkit_role_compaction::COMPACTION_MEDIA_LIMITS_PROVIDES.into());
        }
        let mut ask = json!({"ask":"media_over_limit","media_over":[{"limit":"count","value":0,"actual":2}],
            "inventory":[{"mid":mid,"part":"media:0","wire_bytes":130},{"mid":tool_mid,"part":call,"wire_bytes":130}],"request_bytes":1000});
        if shape != Shape::ClaudeCode {
            ask["session_id"] = json!(rig.runner.session(&rig.key).unwrap().unwrap().session);
        }
        if shape == Shape::Opencode2 {
            ask["step"] = json!(true);
            ask["newest"] = newest;
        }
        if shape == Shape::Pi {
            ask["protocol_version"] = json!(4);
            ask["request_id"] = json!("d8254822-c07d-4c28-9a9e-4e246cb01033");
        }
        // Measure the fallback before contacting the provider can schedule background reads.
        rig.runner
            .transcript_reads_from_start
            .store(0, Ordering::Relaxed);
        rig.host.messages.store(0, Ordering::Relaxed);
        let mut fallback = ask.clone();
        fallback["phase"] = json!("fallback");
        let replaced = rig.runner.answer_media_step_wire(&rig.key, &fallback).await;
        assert_eq!(
            rig.runner
                .transcript_reads_from_start
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            rig.host.messages.load(Ordering::Relaxed),
            3 + usize::from(shape != Shape::Opencode2),
            "{shape:?}"
        );
        let notes = replaced["media_replacements"]
            .as_array()
            .unwrap_or_else(|| panic!("{shape:?}: {replaced}"));
        assert_eq!(notes.len(), 2);
        for (row, part, bytes) in [(&notes[0], "media:0", 70), (&notes[1], call, 11)] {
            assert_eq!(row["reason"], "request_cap", "{replaced}");
            assert_eq!(row["part"], part);
            assert!(
                row["note"]
                    .as_str()
                    .unwrap()
                    .contains(&format!(" bytes={bytes} ")),
                "{row}"
            );
        }
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        let setup = rig.mc.calls_to("compaction.setup").pop().unwrap();
        assert_eq!(
            setup["params"]["rules"].get("media"),
            declared.then(|| json!({"count":{"max":0}})).as_ref()
        );
        assert_eq!(
            setup["params"]["detects"]
                .as_array()
                .unwrap()
                .contains(&json!("media_over_limit")),
            declared
        );
        rig.runner
            .transcript_reads_from_start
            .store(0, Ordering::Relaxed);
        rig.host.messages.store(0, Ordering::Relaxed);
        let nothing = rig.runner.answer_media_step_wire(&rig.key, &ask).await;
        assert_eq!(nothing, json!({"media_outcome":"nothing"}));
        let rides = rig.mc.calls_to("compaction.ride");
        assert_eq!(rides.len(), usize::from(declared));
        if !declared {
            assert_eq!(
                rig.runner
                    .transcript_reads_from_start
                    .load(Ordering::Relaxed),
                0,
                "the held ask cannot ride before the provider declares media limits"
            );
            assert_eq!(rig.host.messages.load(Ordering::Relaxed), 0);
            let session = rig.runner.session(&rig.key).unwrap().unwrap();
            // Drive the exact background operation directly so it can't pass by
            // reading history after the assertions have already run.
            let over = serde_json::from_value(ask["media_over"].clone()).unwrap();
            assert!(rig
                .runner
                .ride_for_media(&rig.key, &session, over, None)
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                rig.runner
                    .transcript_reads_from_start
                    .load(Ordering::Relaxed),
                0,
                "a provider refusal cannot ride before the provider declares media limits"
            );
            assert_eq!(rig.host.messages.load(Ordering::Relaxed), 0);
            assert!(rig.mc.calls_to("compaction.ride").is_empty());
            continue;
        }
        assert_eq!(rides[0]["params"]["causes"], json!(["media_over_limit"]));
        assert_eq!(rides[0]["params"]["media_over"], ask["media_over"]);
        let view = cortexkit_role_compaction::view::View::seal(1, Vec::new());
        *rig.mc.ride_view.lock().unwrap() = Some(json!(view));
        let applied = rig.runner.answer_media_step_wire(&rig.key, &ask).await;
        assert_eq!(applied["media_outcome"], "view", "{applied}");
        assert_eq!(applied["view_version"], 1, "{applied}");
        assert!(applied["plan"].is_object());
        assert_eq!(
            rig.compaction()
                .sessions
                .views(&rig.key)
                .unwrap()
                .applied
                .as_ref()
                .unwrap()
                .version,
            1
        );
        assert_eq!(
            rig.runner.answer_media_step_wire(&rig.key, &fallback).await,
            replaced
        );
        let mut item = ask.clone();
        item["media_over"] = json!([]);
        item["inventory"] = json!([{"mid":mid,"part":"media:1","wire_bytes":90}]);
        let note = rig.runner.answer_media_step_wire(&rig.key, &item).await;
        assert_eq!(note["media_replacements"][0]["reason"], "mime", "{note}");
        assert_eq!(rig.mc.calls_to("compaction.ride").len(), 2);
        let mut full = json!({"managed":true});
        let mut short = json!({"held":{"same":true}});
        rig.runner
            .answer_media_limits_if_full(&rig.key, &mut full)
            .await;
        rig.runner
            .answer_media_limits_if_full(&rig.key, &mut short)
            .await;
        assert_eq!(
            full["media_limits"],
            json!({"count":{"max":0},"image_formats":["png"]})
        );
        assert!(short.get("media_limits").is_none());
        let facts = if shape == Shape::ClaudeCode {
            full["media_limits"].clone()
        } else {
            json!({"full":full,"short":short})
        };
        fixtures.insert(
            shape.harness().into(),
            json!({
                "run_facts": facts,
                "first": {"ask": ask, "view": applied, "nothing": nothing},
                "fallback": {"ask": fallback, "answer": replaced},
                "item_only": {"ask": item, "answer": note},
            }),
        );
    }
    if let Some(path) = std::env::var_os("THALAMUS_TEST_MEDIA_ASK_RECORD") {
        let path = std::path::PathBuf::from(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            serde_json::to_string_pretty(&fixtures).unwrap() + "\n",
        )
        .unwrap();
    }
}

#[cfg(feature = "test-support")]
fn index_media_history(rig: &Rig) {
    // The usual fixture indexes every row as a user message. The media tail
    // needs actual assistant roles, as the real host intake records them.
    rig.index();
    let assistants: Vec<_> = rig
        .host
        .rows
        .lock()
        .unwrap()
        .iter()
        .filter(|row| row["type"] == "assistant" || row["message"]["role"] == "assistant")
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    rig.runner.store.write(&rig.key, |tx| {
        for mid in assistants {
            tx.tx.execute("UPDATE harness_runner_entry SET role='assistant' WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
                rusqlite::params![rig.key, lineage, mid])?;
        }
        Ok(())
    }).unwrap();
}

#[derive(Debug)]
struct SetupWarning {
    level: tracing::Level,
    target: String,
    fields: std::collections::BTreeMap<String, String>,
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn media_digest_boundary_survives_a_pre_media_typed_session_rewrite() {
    use cortexkit_role_compaction::part::PartBody;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
    let shape = Shape::Opencode2;
    let image = |n, at| {
        let mut row = shape.prompt(n, at).remove(0);
        row["files"] = json!([{"mime":"image/png","data":PNG,"source":{"type":"inline"}}]);
        row
    };
    let mut rig = Rig::new(shape, vec![image(0, 1000)]).await;
    rig.index();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_media_boundary WHERE session_ref=?1",
                [&rig.key],
            )?;
            Ok(())
        })
        .unwrap();
    rig.host.rows.lock().unwrap().push(image(1, 2000));
    rig.index();
    let mapped = |entries: Vec<cortexkit_role_compaction::read::Entry>| -> Vec<_> {
        entries
            .into_iter()
            .filter_map(|entry| {
                let part = entry
                    .parts
                    .into_iter()
                    .find(|part| matches!(part.body, PartBody::File(_)))?;
                Some((entry.mid, part.digest, json!(part.body)))
            })
            .collect()
    };
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .compaction_transcript(&rig.key, &session)
        .await
        .unwrap();
    let before = mapped(entries);
    assert_eq!(before.len(), 2);
    assert_ne!(
        before[0].1, before[1].1,
        "the two sides must have distinct image descriptors"
    );
    let boundary = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.media_size_boundary())
        .unwrap();
    assert!(boundary.is_some_and(|ordinal| ordinal > 1));

    let rewritten = if let Some(writer) = std::env::var_os("THALAMUS_TEST_PRE_MEDIA_WRITER") {
        let copy = tempfile::tempdir().unwrap();
        let path = copy.path().join("store.db");
        rig.copy_store(&path);
        let status = std::process::Command::new(writer)
            .args([
                "--exact",
                "runner::pre_media_boundary_probe::pre_media_writer_rewrites_the_typed_session",
                "--nocapture",
            ])
            .env("THALAMUS_TEST_ROLLBACK_MEDIA_STORE", &path)
            .env("THALAMUS_TEST_ROLLBACK_MEDIA_REF", &rig.key)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "the pre-media build could not open and rewrite the store"
        );
        let db = rusqlite::Connection::open(path).unwrap();
        let after: i64 = db
            .query_row(
                "SELECT ordinal FROM harness_runner_media_boundary WHERE session_ref=?1",
                [&rig.key],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(Some(after as u64), boundary);
        let record: String = db
            .query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [&rig.key],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&record).unwrap()["last_activity"],
            9999
        );
        record
    } else {
        // The pre-media writer's typed serialization discarded unknown JSON members.
        serde_json::to_string(&session).unwrap()
    };
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_session SET record=?2 WHERE session_ref=?1",
                rusqlite::params![rig.key, rewritten],
            )?;
            Ok(())
        })
        .unwrap();
    rig.restart();
    rig.host.rows.lock().unwrap().push(image(2, 3000));
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .compaction_transcript(&rig.key, &session)
        .await
        .unwrap();
    let after = mapped(entries);
    assert_eq!(&after[..2], &before);
    assert_eq!(after[2].2, before[1].2);
    assert_eq!(
        rig.runner
            .store
            .read(&rig.key, |tx| tx.media_size_boundary())
            .unwrap(),
        boundary
    );
    let mut ended = session;
    ended.ended_reason = Some("closed".into());
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_session(&ended, 4000))
        .unwrap();
    assert_eq!(
        rig.runner
            .store
            .read(&rig.key, |tx| tx.media_size_boundary())
            .unwrap(),
        None
    );
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn media_notes_survive_restart_and_only_cover_unchanged_visible_parts() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};

    let shape = Shape::Opencode2;
    let mut rows = shape.turns(0, 2, 1, 1_000);
    let mid = rows[0]["id"].as_str().unwrap().to_owned();
    rows[0]["files"] = json!([
        {"mime":"image/png","data":"b25l","source":{"type":"inline"}},
        {"mime":"image/png","data":"dHdv","source":{"type":"inline"}},
    ]);
    let mut rig = Rig::new(shape, rows).await;
    index_media_history(&rig);
    let ask = json!({
        "ask":"media_over_limit", "phase":"fallback", "request_bytes":1000,
        "media_over":[{"limit":"count","value":0,"actual":2}],
        "inventory":[{"mid":mid,"part":"media:0","wire_bytes":130},
                     {"mid":mid,"part":"media:1","wire_bytes":130}],
    });
    let route = crate::bridge::shim_v4::PI_STEP;
    rig.runner.stop_before_keeping(&rig.key);
    let answer = rig
        .runner
        .answer_once(&rig.key, route, "media-replacement", || async {
            Ok::<_, ()>(rig.runner.answer_media_step_wire(&rig.key, &ask).await)
        })
        .await
        .unwrap();
    // The test tripwire that skips the post-handler save was never reached.
    assert!(rig
        .runner
        .stops_at(&rig.key, crate::runner::answers::BEFORE_KEEPING));
    let replay: Result<Value, ()> = rig
        .runner
        .answer_once(&rig.key, route, "media-replacement", || async {
            panic!("a retry must find the reply already stored alongside the notes");
        })
        .await;
    assert_eq!(replay.unwrap(), answer);
    assert_eq!(answer["media_outcome"], "replace", "{answer}");
    let note = |at: usize, part: &str| {
        json!({
            "mid":mid,"part":part,"note":answer["media_replacements"][at]["note"],
        })
    };
    let expected = json!([note(0, "media:0"), note(1, "media:1")]);
    rig.restart();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_session(&session, 2_000))
        .unwrap();
    let record = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    let moved = crate::move_sessions::moved_record(
        &record.to_string(),
        &rig.key,
        "destination",
        crate::MODULE_ID,
        None,
    )
    .unwrap();
    assert!(record.get("media_notes").is_some());
    assert!(serde_json::from_str::<Value>(&moved)
        .unwrap()
        .get("media_notes")
        .is_none());
    for (field, should_serve) in [("plan", true), ("ride_plan", true), ("held", false)] {
        let mut reply = json!({});
        reply[field] = json!({"same":!should_serve});
        rig.runner
            .answer_media_notes_if_full(&rig.key, &mut reply)
            .await;
        assert_eq!(reply.get("media_notes"), should_serve.then_some(&expected));
    }
    rig.host.rows.lock().unwrap()[0]["files"][0]["data"] = json!("cHJpdmF0ZS1jaGFuZ2U=");
    assert_eq!(
        json!(rig.runner.media_notes(&rig.key).await),
        json!([note(1, "media:1")])
    );
    rig.host.rows.lock().unwrap()[0]["files"][0]["data"] = json!("b25l");

    let mut stored = rig.stored();
    std::sync::Arc::make_mut(&mut stored.views).applied = Some(View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: mid.clone(),
                part: Some("file:1".into()),
            },
        )],
    ));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    assert_eq!(
        json!(rig.runner.media_notes(&rig.key).await),
        json!([note(0, "media:0")])
    );
    std::sync::Arc::make_mut(&mut stored.views).applied = Some(View::seal(
        2,
        vec![Edit::new(2, EditOp::Cut { through: mid })],
    ));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    assert!(rig.runner.media_notes(&rig.key).await.is_empty());
    let record = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    assert!(record.get("media_notes").is_none());

    std::sync::Arc::make_mut(&mut stored.views).applied = None;
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    assert_eq!(
        rig.runner.answer_media_step_wire(&rig.key, &ask).await["media_outcome"],
        "replace"
    );
    let mut ended = session;
    ended.ended_reason = Some("closed".into());
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_session(&ended, 3_000))
        .unwrap();
    let record = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap();
    assert!(record.get("media_notes").is_none());
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn media_reply_search_does_not_read_past_its_bounded_index_tail() {
    use std::sync::atomic::Ordering;

    let shape = Shape::Opencode2;
    let mut rows = shape.turns(0, 1, 1, 1_000);
    rows[0]["files"] = json!([{"mime":"image/png","data":"cG5n","source":{"type":"inline"}}]);
    let mid = rows[0]["id"].clone();
    for next in rows.len()..rows.len() + 140 {
        rows.extend(shape.prompt(next, 1_000 + next as u64));
    }
    let rig = Rig::new(shape, rows).await;
    index_media_history(&rig);
    rig.runner
        .transcript_reads_from_start
        .store(0, Ordering::Relaxed);
    rig.host.messages.store(0, Ordering::Relaxed);
    let refused = rig
        .runner
        .answer_media_step_wire(
            &rig.key,
            &json!({
                "ask":"media_over_limit", "phase":"fallback", "request_bytes":1000,
                "media_over":[{"limit":"count","value":0,"actual":1}],
                "inventory":[{"mid":mid,"part":"media:0","wire_bytes":130}],
            }),
        )
        .await;
    assert_eq!(
        refused,
        json!({"media_outcome":"refused","refused":"media_too_large"})
    );
    assert_eq!(
        rig.runner
            .transcript_reads_from_start
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(rig.host.messages.load(Ordering::Relaxed), 1);
}

#[derive(Clone, Default)]
struct SetupWarnings(std::sync::Arc<std::sync::Mutex<Vec<SetupWarning>>>);

impl crate::test_tracing::Capture for SetupWarnings {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(std::collections::BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Fields(Default::default());
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            message.contains("no hosted harness can start a session from a send")
        }) {
            self.0.lock().unwrap().push(SetupWarning {
                level: *event.metadata().level(),
                target: event.metadata().target().into(),
                fields: fields.0,
            });
        }
    }
}

/// Only a Setup with no host able to start the provider's children warns. Reads of
/// the same session's facts must not repeat that warning.
#[tokio::test]
async fn setup_warns_once_when_no_host_can_start_its_providers_children() {
    let log = SetupWarnings::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let count = || log.0.lock().unwrap().len();
    let mut reference = String::new();
    for (shape, hosted) in [
        (Shape::Pi, vec![Shape::Pi]),
        (Shape::Pi, vec![Shape::Pi, Shape::ClaudeCode]),
        (Shape::ClaudeCode, vec![Shape::ClaudeCode]),
        (Shape::Opencode2, vec![Shape::Opencode2]),
    ] {
        let rig = Rig::with_hosts(shape, shape.turns(0, 2, 1, 1_000), &hosted).await;
        rig.mc
            .unrecorded
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let before_facts = count();
        let facts = rig
            .runner
            .compaction_facts(&session)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count(), before_facts, "facts warned for {hosted:?}");
        let route = rig.runner.compaction_route(&session, &facts).unwrap();
        let warnings_per_setup = usize::from(hosted == [Shape::Pi]);
        // Call Setup directly on this current-thread runtime so the observer sees it.
        for _ in 0..2 {
            let before_setup = count();
            rig.compaction()
                .sessions
                .setup(&rig.key, &facts, route.as_ref(), &[], rig.at_ms)
                .await
                .unwrap();
            assert_eq!(count(), before_setup + warnings_per_setup, "{hosted:?}");
            rig.runner.compaction_facts(&session).await.unwrap();
            assert_eq!(count(), before_setup + warnings_per_setup, "facts warned");
        }
        assert_eq!(rig.mc.calls_to("compaction.setup").len(), 2);
        if hosted == [Shape::Pi] {
            reference = rig.key.clone();
        }
    }
    let warnings = log.0.lock().unwrap();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    for warning in warnings.iter() {
        assert_eq!(warning.level, tracing::Level::WARN);
        assert_eq!(warning.target, "runner");
        assert_eq!(warning.fields["session"], reference);
        assert_eq!(warning.fields["harness"], "pi");
        assert_eq!(
            warning.fields["message"],
            "no hosted harness can start a session from a send, so the compaction provider's child sessions (summarizers) cannot start"
        );
    }
}

/// An OpenCode 2 session's Setup names no harness for its provider's children: its own
/// host creates them, and an absent `child_harness` means the session's own harness.
#[tokio::test]
async fn an_opencode2_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::Opencode2, &[Shape::Opencode2]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
}

/// A Claude Code session's children stay on its own host, even when OpenCode 2 is hosted.
/// Setup also declares `view_anchor`, so the provider may name `built_through` and
/// `new_signed` in its views.
#[tokio::test]
async fn a_claude_code_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::ClaudeCode, &[Shape::ClaudeCode, Shape::Opencode2]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
    assert_eq!(setup["view_anchor"], true, "{setup}");
}

/// `session.applied_view` names the module the daemon attested for the route whose
/// `session.apply_view` handed the view over, once the view applies at a step boundary;
/// before then it answers no view and no module.
async fn the_applied_view_names_the_module_that_handed_it_over(shape: Shape) {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    rig.step(&system, &tools).await;
    let applied = |rig: &Rig| {
        let runner = rig.runner.clone();
        let provider = rig.provider.clone();
        async move {
            runner
                .compaction_serve(
                    &provider,
                    cortexkit_role_compaction::ops::SESSION_APPLIED_VIEW,
                    json!({}),
                )
                .await
                .unwrap()
        }
    };
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
            },
        )],
    );
    let answer = rig
        .runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            json!({"view": view}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    assert_eq!(
        applied(&rig).await,
        json!({}),
        "the view applies at the next step"
    );
    rig.step(&system, &tools).await;
    assert_eq!(
        applied(&rig).await,
        json!({"view": view, "applied_by": "magic-context"})
    );
}

#[tokio::test]
async fn opencode2_the_applied_view_names_the_module_that_handed_it_over() {
    the_applied_view_names_the_module_that_handed_it_over(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_the_applied_view_names_the_module_that_handed_it_over() {
    the_applied_view_names_the_module_that_handed_it_over(Shape::Pi).await;
}
