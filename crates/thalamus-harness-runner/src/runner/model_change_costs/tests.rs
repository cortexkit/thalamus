use super::*;
use crate::runner::{
    model_change::tier_for_head_choice,
    service_tier::ServiceTier,
    stand_in::{self, Fixture},
    store::entries::{EntryInput, SourceCheckpoint},
};

const OLD: &str = "claude-opus-5-5";
const NEW: &str = "other-model";

pub(in crate::runner) struct Rig {
    pub(in crate::runner) f: Fixture,
    owner: Binding,
    pub(in crate::runner) reference: String,
    pub(in crate::runner) run: String,
}

impl Rig {
    pub(in crate::runner) async fn start(harness: &'static str) -> Self {
        Self::start_with_send_model(harness, false).await
    }

    async fn start_with_send_model(harness: &'static str, fixed: bool) -> Self {
        let f = stand_in::fixture_for(harness);
        let mut owner = stand_in::owner();
        owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let reference = owner.session_ref().unwrap();
        let mut plan = crate::runner::tests::worker_plan();
        plan["model"] = picked(OLD, "low");
        let mut request = json!({"send_id":"starter", "prompt":"start", "plan":plan});
        if fixed {
            request["model"] = picked(OLD, "low");
        }
        let reply = f.call(&owner, ops::SESSION_SEND, request).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let status = if reply["run_id"].is_string() {
            reply
        } else {
            f.call(
                &owner,
                ops::SESSION_SEND_STATUS,
                json!({"send_id":"starter"}),
            )
            .await
            .unwrap()
        };
        let run = status["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("no run at start: {status}"))
            .to_owned();
        let rig = Self {
            f,
            owner,
            reference,
            run,
        };
        let mut session = rig.session();
        let mut model = ModelRef::new("anthropic", OLD);
        model.variant = Some("low".into());
        session.change.last_request = Some(plan_notes::RequestMark {
            route: Some(format!("anthropic/{OLD}")),
            selection: Some(RequestSelection::new(harness, model, None)),
            run_id: Some(rig.run.clone()),
            ..Default::default()
        });
        rig.f
            .runner
            .store
            .write(&rig.reference, |tx| {
                tx.put_session(&session, rig.f.runner.now())
            })
            .unwrap();
        rig.update_run(|run| {
            run.state = "active".into();
            run.model = Some(thalamus_harness::ledger::RunModel {
                provider: "anthropic".into(),
                model: OLD.into(),
                variant: Some("low".into()),
            });
        });
        rig.f.runner.set_mid_run_model(true);
        rig
    }

    pub(in crate::runner) fn session(&self) -> SessionRecord {
        self.f.runner.session(&self.reference).unwrap().unwrap()
    }

    fn update_run(&self, edit: impl FnOnce(&mut RunRecord)) {
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                let mut run = tx.run_state::<RunRecord>(&self.run)?.unwrap();
                edit(&mut run);
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }

    async fn read(&self, model: &str, variant: &str) -> Value {
        self.f
            .call(&self.owner, OP, json!({"model": picked(model, variant)}))
            .await
            .unwrap()
    }

    fn append(&self, mid: &str, profile: &str, role: &str, row: &Value, run: Option<&str>) -> u64 {
        let raw = row.to_string();
        let codec = store::entry_codec::for_profile(profile).unwrap();
        let entry = codec.decode(row);
        let lineage = self.session().lineage;
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                tx.append_entries_as(
                    profile,
                    &lineage,
                    &[EntryInput {
                        mid,
                        raw: &raw,
                        written_at: 300,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: &entry.semantic_digest,
                        entry_digest: &entry.content_digest,
                        run_id: run,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint {
                        epoch: None,
                        revision: None,
                        cursor: None,
                    },
                )
            })
            .unwrap()
            - 1
    }

    pub(in crate::runner) fn append_opencode(&self, mid: &str, run: Option<&str>) -> u64 {
        self.append(
            mid,
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
            "assistant",
            &json!({
                "id":mid, "type":"assistant", "time":{"created":200,"completed":300},
                "model":{"providerID":"anthropic","id":OLD}, "finish":"tool-calls",
                "tokens":{"input":13,"output":100,"cache":{"read":7,"write":2}},
                "content":[{"type":"reasoning", "text":"think", "native":{"signature":"signed"}}]
            }),
            run,
        )
    }
}

#[tokio::test]
async fn selected_turn_gets_a_model_change_basis_but_an_explicit_model_does_not() {
    let rig = Rig::start_with_send_model(host::OPENCODE2, true).await;
    assert!(rig.read(NEW, "high").await.get("basis").is_none());

    let head = crate::runner::head_selection::Choice {
        provider: "anthropic".into(),
        model: NEW.into(),
        variant: Some("high".into()),
        service_tier: ServiceTier::Fast,
        at_ms: 0,
    };
    let tag = |field: Option<&str>| {
        rig.f
            .runner
            .store
            .write(&rig.reference, |tx| {
                let run: RunRecord = tx.run(&rig.run)?.unwrap();
                assert_eq!(run.state, "active");
                let mut send: SendRecord = tx.send(&run.send_id)?.unwrap();
                assert!(send.fields.contains_key("model"));
                send.requested_tier = Some(ServiceTier::Standard);
                if field.is_none() {
                    assert_eq!(
                        tier_for_head_choice(&head, Some(&send)),
                        ServiceTier::Standard
                    );
                }
                send.delivery = crate::runner::selected_turn::MODE.into();
                assert_eq!(tier_for_head_choice(&head, Some(&send)), ServiceTier::Fast);
                if let Some(field) = field {
                    send.fields.insert(field.into(), String::new());
                }
                tx.put_send(&run.send_id, &send)
            })
            .unwrap();
    };
    tag(None);
    assert!(rig.read(NEW, "high").await["basis"].is_string());

    tag(Some("account_route"));
    assert!(rig.read(NEW, "high").await.get("basis").is_none());
}

fn picked(model: &str, variant: &str) -> Value {
    json!({"provider":"anthropic", "model": model, "variant": variant})
}

fn has(reply: &Value, list: &str, code: &str) -> bool {
    reply[list]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["code"] == code)
}

#[tokio::test]
async fn off_by_default_and_unknown_until_it_is_switched_on() {
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        let f = stand_in::fixture_for(harness);
        let mut owner = stand_in::owner();
        owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let describe = br#"{"method":"role.describe"}"#;
        let said = || async {
            let description = f.runner.dispatch(&owner, describe).await.unwrap();
            description.contains(OP) && description.contains(GROUP)
        };
        assert!(!said().await);
        let error = f
            .call(&owner, OP, json!({"model": picked(OLD, "low")}))
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::INVALID_PARAMS);
        assert_eq!(error.detail, Some(json!({"field":"method"})));
        f.runner.set_mid_run_model(true);
        assert!(said().await);
        assert!(f.runner.serves_method(harness, OP));
    }
}

#[tokio::test]
async fn same_selection_costs_nothing_and_yields_a_basis_for_its_run() {
    let rig = Rig::start(host::OPENCODE2).await;
    let same = rig.read(OLD, "low").await;
    assert_eq!(same["current"], picked(OLD, "low"));
    assert_eq!(same["run_id"], rig.run);
    assert_eq!(same["ask"], false);
    assert_eq!(same["next_step"], json!([]));
    assert_eq!(same["next_run"], json!([]));
    let basis = same["basis"].as_str().unwrap();
    let mut selection: PlanModel = serde_json::from_value(same["current"].clone()).unwrap();
    assert!(model_basis_matches(basis, &rig.run, &selection));
    assert!(!model_basis_matches(basis, "another-run", &selection));
    selection.variant = Some("high".into());
    assert!(!model_basis_matches(basis, &rig.run, &selection));
    let stranger = stand_in::binding_as("stranger");
    assert!(rig
        .f
        .call(&stranger, OP, json!({"model":picked(OLD,"low")}))
        .await
        .is_err());
}

#[tokio::test]
async fn priority_alone_costs_the_cache_but_keeps_reasoning() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.update_run(|run| run.effort_change_cache = Some(true));
    let mut model = picked(OLD, "low");
    model["service_tier"] = json!("fast");
    let reply = rig
        .f
        .call(&rig.owner, OP, json!({"model":model}))
        .await
        .unwrap();
    assert_eq!(reply["ask"], true, "{reply}");
    for when in ["next_step", "next_run"] {
        assert!(has(&reply, when, CACHE_LOST), "{reply}");
        assert!(!has(&reply, when, REASONING_LOST));
    }
}

#[tokio::test]
async fn an_effort_only_change_follows_the_frozen_ride_fact() {
    let rig = Rig::start(host::OPENCODE2).await;
    for keeps in [Some(true), Some(false), None] {
        rig.update_run(|run| run.effort_change_cache = keeps);
        let reply = rig.read(OLD, "high").await;
        assert_eq!(reply["ask"], keeps != Some(true), "{reply}");
        assert_eq!(
            has(&reply, "next_step", CACHE_LOST),
            keeps != Some(true),
            "{reply}"
        );
        assert!(!has(&reply, "next_step", REASONING_LOST));
    }
}

#[tokio::test]
async fn an_explicit_send_does_not_follow_the_session() {
    let rig = Rig::start_with_send_model(host::OPENCODE2, true).await;
    let reply = rig.read(NEW, "high").await;
    assert_eq!(reply["ask"], false);
    assert!(reply.get("basis").is_none());
    assert!(reply.get("run_id").is_none());
    assert!(has(&reply, "next_run", CACHE_LOST));
}

#[tokio::test]
async fn unavailable_reports_the_catalogs_model_missing_cause() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.f.runner.serves.replace(
        host::OPENCODE2,
        Some(vec![serves::explicit_models(
            "anthropic".into(),
            [OLD.to_owned()].into(),
        )]),
    );
    let reply = rig.read(NEW, "high").await;
    let entry = reply["next_run"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["code"] == UNAVAILABLE)
        .unwrap_or_else(|| panic!("{reply}"));
    let cause = &entry["values"]["causes"][0];
    assert_eq!(cause["code"], "model_missing", "{cause}");
    assert_eq!(cause["module"], "llm-runner", "{cause}");
}

#[tokio::test]
async fn earlier_reasoning_and_turn_reasoning_are_separate_and_the_floor_covers_both() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| {
            let mut past = tx.run_state::<RunRecord>(&rig.run)?.unwrap();
            past.run_id = "past".into();
            past.state = "error".into();
            tx.put_run_state("past", &past)
        })
        .unwrap();
    rig.append_opencode("past-reply", Some("past"));
    let past = rig.read(NEW, "high").await;
    assert!(has(&past, "next_step", REASONING_LOST), "{past}");
    assert!(!has(&past, "next_step", TURN_REASONING_LOST));
    let ordinal = rig.append_opencode("turn-reply", Some(&rig.run));
    let both = rig.read(NEW, "high").await;
    assert!(has(&both, "next_step", REASONING_LOST));
    assert!(has(&both, "next_step", TURN_REASONING_LOST));
    assert!(!has(&both, "next_run", TURN_REASONING_LOST));
    assert!(
        both["next_run"]
            .as_array()
            .unwrap()
            .contains(&json!({"code": CACHE_LOST, "values":{"tokens_at_most":22}})),
        "{both}"
    );
    rig.f
        .runner
        .store
        .snapshot(&rig.reference, |tx| {
            let raw: String = tx.tx.query_row(
                "SELECT usage FROM harness_runner_run_summary WHERE session_ref=?1 AND run_id=?2",
                params![tx.session_ref, rig.run],
                |row| row.get(0),
            )?;
            let totals: cortexkit_role_llm_runner::run::RunUsage = decode_index(&raw)?;
            assert_eq!(totals.input_tokens, Some(13));
            Ok(())
        })
        .unwrap();

    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| {
            tx.put_signed_floor(&signed_floor::Floor {
                through_mid: "turn-reply".into(),
                through_ordinal: ordinal,
                tools_digest: "updated".into(),
                signed_parts: Some(cortexkit_role_compaction::rules::SignedParts::Bound),
            })
        })
        .unwrap();
    let stripped = rig.read(NEW, "high").await;
    assert!(!has(&stripped, "next_step", REASONING_LOST), "{stripped}");
    assert!(!has(&stripped, "next_step", TURN_REASONING_LOST));

    rig.update_run(|run| run.state = "error".into());
    let idle = rig.read(NEW, "high").await;
    assert_eq!(idle["ask"], false);
    assert!(idle.get("basis").is_none());
    assert!(has(&idle, "next_run", CACHE_LOST));
}

#[tokio::test]
async fn compares_request_size_and_indexed_picture_with_new_model_limits() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.append(
        "photo",
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
        "user",
        &json!({
            "id":"photo", "type":"user", "files":[{"mime":"image/png", "data":"AA=="}]
        }),
        Some(&rig.run),
    );
    rig.append_opencode("finished", Some(&rig.run));
    let facts = ChangeFacts {
        context: Some(26),
        output: Some(6),
        modalities: Some(vec!["text".into()]),
        ..Default::default()
    };
    let picked = serde_json::from_value(picked(NEW, "high")).unwrap();
    let session = rig.session();
    let reply = rig
        .f
        .runner
        .store
        .snapshot(&rig.reference, |tx| {
            rig.f
                .runner
                .project_model_costs(tx, &session, &picked, Some(&facts), Costs::default())
        })
        .unwrap()
        .unwrap();
    let step = reply["next_step"].as_array().unwrap();
    assert!(
        step.contains(&json!({"code":TOO_LONG, "values":{"tokens":22,"limit_tokens":20}})),
        "{reply}"
    );
    assert!(
        step.contains(
            &json!({"code":ATTACHMENTS_UNREADABLE, "values":{"pictures":1,"documents":0}})
        ),
        "{reply}"
    );
}

#[test]
fn media_count_limit_drops_only_the_excess() {
    let media = ["image/png", "application/pdf", "image/png"].map(|mime| Media {
        mime: mime.into(),
        size: 12,
        edge: Some(32),
    });
    let mut facts = ChangeFacts {
        modalities: Some(vec!["image".into(), "pdf".into()]),
        counted_media_max: Some(2),
        ..Default::default()
    };
    assert_eq!(media_losses(&media, Some(&facts)), Some((1, 0)));
    facts.counted_media_max = Some(3);
    assert_eq!(media_losses(&media, Some(&facts)), Some((0, 0)));
}

#[tokio::test]
async fn newest_512_rows_are_enough_to_warn_without_a_whole_chat_read() {
    let rig = Rig::start(host::OPENCODE2).await;
    let lineage = rig.session().lineage;
    rig.f.runner.store.write(&rig.reference, |tx| {
        tx.tx.execute("WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i+1 FROM n WHERE i<20009)
            INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes,raw)
            SELECT ?1,?2,i,'row-'||i,0,'tool','host','','',0,2,'{}' FROM n", params![tx.session_ref, lineage])?;
        Ok(())
    }).unwrap();
    let tail = rig
        .f
        .runner
        .store
        .snapshot(&rig.reference, |tx| Tail::read(tx, &lineage))
        .unwrap();
    assert_eq!(tail.0.len(), 512);
    assert_eq!(tail.0.last().unwrap().ordinal, 19_498);
    let reply = rig.read(NEW, "high").await;
    assert!(has(&reply, "next_step", REASONING_LOST), "{reply}");
    assert!(!has(&reply, "next_step", TURN_REASONING_LOST));
}

#[tokio::test]
async fn pi_reports_costs_from_its_journal_row() {
    let rig = Rig::start(host::PI).await;
    rig.append("pi-reply", crate::compaction::PI_SERIALIZER_PROFILE, "assistant", &json!({
        "id":"pi-reply", "type":"message", "message":{"role":"assistant", "api":"anthropic-messages",
            "provider":"anthropic", "model":OLD, "stopReason":"toolUse",
            "content":[{"type":"thinking", "thinking":"studying", "thinkingSignature":"signed"}],
            "usage":{"input":5,"output":70,"cacheRead":11,"cacheWrite":9}, "timestamp":300}
    }), Some(&rig.run));
    let reply = rig.read(NEW, "high").await;
    assert!(has(&reply, "next_step", TURN_REASONING_LOST), "{reply}");
    assert!(
        reply["next_run"]
            .as_array()
            .unwrap()
            .contains(&json!({"code": CACHE_LOST, "values":{"tokens_at_most":25}})),
        "{reply}"
    );
}

#[tokio::test]
async fn claude_code_reports_costs_from_its_anthropic_row() {
    let rig = Rig::start(host::CLAUDE_CODE).await;
    rig.append(
        "claude-reply",
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
        "assistant",
        &json!({
            "id":"claude-reply", "message":{"role":"assistant",
                "content":[{"type":"thinking", "thinking":"studying", "signature":"signed"}]}
        }),
        Some(&rig.run),
    );
    let reply = rig.read(NEW, "high").await;
    assert!(has(&reply, "next_step", TURN_REASONING_LOST), "{reply}");
    assert!(
        reply["next_run"]
            .as_array()
            .unwrap()
            .contains(&json!({"code": CACHE_LOST})),
        "{reply}"
    );
}

#[tokio::test]
async fn antigravity_reports_costs_from_its_gemini_row() {
    let rig = Rig::start(host::ANTIGRAVITY).await;
    rig.append("gemini-reply", crate::compaction::GEMINI_SERIALIZER_PROFILE, "assistant", &json!({
        "id":"gemini-reply", "role":"model", "parts":[{"thought":true, "text":"studying", "thoughtSignature":"signed"}],
        "status":3, "createdAt":200, "finishedAt":300
    }), Some(&rig.run));
    let reply = rig.read(NEW, "high").await;
    assert!(has(&reply, "next_step", TURN_REASONING_LOST), "{reply}");
    assert!(
        reply["next_run"]
            .as_array()
            .unwrap()
            .contains(&json!({"code": CACHE_LOST})),
        "{reply}"
    );
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-model-change-costs-v1"
);

/// The answers that apps see, compared with the published set, or written into the folder that
/// `THALAMUS_MODEL_CHANGE_COSTS_SAMPLES` names.
#[tokio::test]
async fn the_published_samples_are_what_the_cost_read_answers() {
    const RUN: &str = "run_000000000000000000000001";
    let mut samples = BTreeMap::new();
    let mut add = |name: &str, rig: &Rig, mut reply: Value| {
        // A run's id is random, and the basis follows from it.
        if reply["run_id"].is_string() {
            assert_eq!(reply["run_id"], rig.run, "{name}");
            let current: PlanModel = serde_json::from_value(reply["current"].clone()).unwrap();
            assert_eq!(reply["basis"], model_basis_of(&rig.run, &current), "{name}");
            reply["run_id"] = json!(RUN);
            reply["basis"] = json!(model_basis_of(RUN, &current));
        }
        let text = serde_json::to_string_pretty(&reply).unwrap() + "\n";
        samples.insert(format!("{name}.json"), text);
    };

    let rig = Rig::start(host::OPENCODE2).await;
    add("same-model.reply", &rig, rig.read(OLD, "low").await);
    rig.update_run(|run| run.effort_change_cache = Some(true));
    add(
        "effort-costs-nothing.reply",
        &rig,
        rig.read(OLD, "high").await,
    );
    // No request of this chat has been measured yet.
    let uncounted = rig.read(NEW, "high").await;
    assert_eq!(uncounted["next_step"], json!([{"code": CACHE_LOST}]));
    assert_eq!(uncounted["ask"], true);
    add("a-cost-without-a-number.reply", &rig, uncounted);
    rig.append_opencode("first-reply", Some(&rig.run));
    rig.update_run(|run| run.effort_change_cache = Some(false));
    add(
        "effort-costs-the-cache.reply",
        &rig,
        rig.read(OLD, "high").await,
    );
    add("another-model.reply", &rig, rig.read(NEW, "high").await);

    rig.append(
        "photo",
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
        "user",
        &json!({"id":"photo", "type":"user", "files":[{"mime":"image/png", "data":"AA=="}]}),
        Some(&rig.run),
    );
    let small = ChangeFacts {
        context: Some(26),
        output: Some(6),
        modalities: Some(vec!["text".into()]),
        ..Default::default()
    };
    let model = serde_json::from_value(picked(NEW, "high")).unwrap();
    let mut costs = Costs::default();
    costs.add(EFFORT_REPLACED, Some(json!({"from": "max", "to": "high"})));
    let session = rig.session();
    let reply = rig.f.runner.store.snapshot(&rig.reference, |tx| {
        let runner = &rig.f.runner;
        runner.project_model_costs(tx, &session, &model, Some(&small), costs)
    });
    add("a-smaller-model.reply", &rig, reply.unwrap().unwrap());

    let only_old = serves::explicit_models("anthropic".into(), [OLD.to_owned()].into());
    let serves = &rig.f.runner.serves;
    serves.replace(host::OPENCODE2, Some(vec![only_old]));
    add("not-offered.reply", &rig, rig.read(NEW, "high").await);
    serves.replace(host::OPENCODE2, None);

    rig.update_run(|run| run.state = "error".into());
    add("no-turn-runs.reply", &rig, rig.read(NEW, "high").await);

    let rig = Rig::start_with_send_model(host::OPENCODE2, true).await;
    add(
        "turn-with-its-own-model.reply",
        &rig,
        rig.read(NEW, "high").await,
    );

    // The chat's last request was recorded by a version that didn't say for which model.
    let rig = Rig::start(host::OPENCODE2).await;
    let mut session = rig.session();
    session.change.last_request = Some(Default::default());
    let store = &rig.f.runner.store;
    let write = store.write(&rig.reference, |tx| tx.put_session(&session, 1));
    write.unwrap();
    let unknown = rig.read(NEW, "high").await;
    assert_eq!(
        (&unknown["next_step"], &unknown["ask"]),
        (&json!([]), &json!(true))
    );
    add("costs-unknown.reply", &rig, unknown);

    let request = json!({"method": OP, "params": {"model": picked(NEW, "high")}});
    let text = serde_json::to_string_pretty(&request).unwrap() + "\n";
    samples.insert("request.json".into(), text);
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_MODEL_CHANGE_COSTS_SAMPLES", samples);
}
