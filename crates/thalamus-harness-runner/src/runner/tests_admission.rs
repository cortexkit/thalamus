//! Who a route acts for: a session's routes bind its own harness and session, and a
//! route a flow or run carries is never the session's owner. Admission refuses before
//! anything is observed or written.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use std::sync::atomic::Ordering;

/// A session's routes bind its own harness and session, the identity its compaction route
/// binds, whether or not its plan names a compaction provider.
#[tokio::test]
async fn a_sessions_bind_is_its_own_harness_and_session() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hi", "send_id": "s1"}),
    )
    .await
    .unwrap();
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let launch = serde_json::to_value(&session.launch).unwrap();
    assert!(
        launch.get("owner_session").is_none() && launch.get("owner_principal").is_none(),
        "a host that does not declare billing roots before spawn must omit both launch owner fields"
    );
    let bind = session.session_bind();
    assert_eq!(
        (
            bind.identity.harness.as_str(),
            bind.identity.session.as_str()
        ),
        (session.harness.as_str(), session.session.as_str()),
        "the identity compaction_route binds"
    );
}

#[tokio::test]
async fn restarting_host_reads_admitted_tools_from_the_record() {
    let mut f = fixture();
    f.host.serves_admitted.store(true, Ordering::SeqCst);
    assert!(!f.host.in_place.load(Ordering::SeqCst));
    let binding = owner();
    let mut request = send("hello", "first");
    request["plan"] = worker_plan();
    f.call(&binding, "session.send", request).await.unwrap();
    let admitted = f.host.launches.lock().unwrap()[0]
        .open_surface
        .as_ref()
        .unwrap()
        .tools
        .clone();
    assert!(admitted.iter().any(|tool| tool["name"] == "bash"));

    // A replacement process reads the record rather than the original launch request.
    f.restart();
    let reference = binding.session_ref().unwrap();
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    f.runner.relaunch(&reference, &mut record).await.unwrap();
    assert_eq!(f.host.launches.lock().unwrap().len(), 2);
    let restored = f.runner.surface_on_record(&reference).unwrap();
    assert_eq!(restored["tools"], json!(admitted));
}

fn writes(f: &Fixture) -> (u64, u64) {
    (
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        // Read after this call's own two statements, so that counting does not itself
        // change the store's change count.
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
    )
}

async fn refused_without_effects(f: &Fixture, binding: &Binding, method: &str, params: Value) {
    let observed = f.host.observations.load(Ordering::SeqCst);
    let before = writes(f);
    let error = if method == "session.subscribe" {
        f.runner.subscribe(binding, &params).await.err()
    } else {
        f.call(binding, method, params).await.err()
    };
    assert_eq!(
        f.host.observations.load(Ordering::SeqCst),
        observed,
        "a refused session operation observed the host: {method}"
    );
    assert_eq!(
        writes(f),
        before,
        "a refused session operation wrote: {method}"
    );
    assert_eq!(
        error
            .expect("a forbidden session operation was accepted")
            .code,
        errors::SCOPE_OWNER_MISMATCH,
        "{method}"
    );
}

async fn refused_reads(f: &Fixture, binding: &Binding, run_id: &Value) {
    for (method, params) in [
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("session.resolve", json!({"tag": "\u{a7}1\u{a7}"})),
        ("session.subscribe", json!({"from": "start"})),
        ("run.status", json!({"run_id": run_id})),
        ("run.result", json!({"run_id": run_id})),
        ("run.tool_calls", json!({"run_id": run_id})),
        ("send.status", json!({"send_id": "first"})),
    ] {
        refused_without_effects(f, binding, method, params).await;
    }
}

/// A route a flow or run carries acts for that flow or run, never as the scope's owner,
/// even when it attests the owner's own principal: it may neither read nor act on the
/// owner's session, and nothing is observed or written for it. The same principal on a
/// plain route is still the owner.
#[tokio::test]
async fn the_owners_principal_on_a_flow_or_run_route_is_not_the_owner() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let mut carried = owner();
        let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
        attributes.flow_id = flow_id.map(str::to_owned);
        attributes.run_id = run_id.map(str::to_owned);
        refused_reads(&f, &carried, &reply["run_id"]).await;
        for (method, params) in [
            (
                "session.send",
                json!({"send_id": "carried", "prompt": "hi"}),
            ),
            ("run.cancel", json!({"run_id": reply["run_id"]})),
            ("session.refresh", json!({})),
        ] {
            refused_without_effects(&f, &carried, method, params).await;
        }
    }
    f.call(&owner(), "session.head", json!({}))
        .await
        .expect("the owner on a plain route reads its session");
}

/// A local operator tool's route, one that presents no consumer identity (`direct`), may
/// read any session, as on Broca, but never act on it: a send, cancel or refresh from it
/// is refused before anything is observed or written, and so are the reads outside the
/// operator set, such as another sender's send status.
#[tokio::test]
async fn a_direct_route_reads_any_session_and_acts_on_none() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    let mut operator = owner();
    operator.principal = Some(Principal::Direct);
    for (method, params) in [
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("session.history", json!({})),
        ("run.status", json!({"run_id": reply["run_id"]})),
    ] {
        f.call(&operator, method, params)
            .await
            .unwrap_or_else(|error| panic!("{method}: {error:?}"));
    }
    for (method, params) in [
        ("send.status", json!({"send_id": "first"})),
        (
            "session.send",
            json!({"send_id": "operator", "prompt": "hi"}),
        ),
        ("run.cancel", json!({"run_id": reply["run_id"]})),
        ("session.refresh", json!({})),
        ("run.result", json!({"run_id": reply["run_id"]})),
        ("run.tool_calls", json!({"run_id": reply["run_id"]})),
    ] {
        refused_without_effects(&f, &operator, method, params).await;
    }
    let mut unverified = owner();
    unverified.principal = Some(Principal::Unverified);
    refused_without_effects(&f, &unverified, "session.read", json!({})).await;
}

/// Every `run.cancel` admission lets through logs one line naming the session, the caller,
/// the run it named and the answer, whether it stopped a run or named one that isn't
/// running, so a Stop that named the wrong run can be told from one that never arrived. A
/// caller admission refuses never reaches it; the caller sees that refusal by code.
#[tokio::test]
async fn every_run_cancel_logs_the_run_it_named_and_the_answer() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&["run.cancel"]);
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    let running = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.call(
        &owner(),
        "run.cancel",
        json!({"run_id": "run_not_this_one"}),
    )
    .await
    .unwrap();
    f.call(&owner(), "run.cancel", json!({"run_id": running}))
        .await
        .unwrap();
    let logged: Vec<(String, String)> = lines
        .taken()
        .into_iter()
        .map(|line| {
            assert_eq!(line.target, "runner", "{line:?}");
            assert_eq!(
                line.fields["session"],
                owner().session_ref().unwrap(),
                "{line:?}"
            );
            assert!(line.fields.contains_key("caller"), "{line:?}");
            (
                line.fields["run_id"].clone(),
                line.fields["outcome"].clone(),
            )
        })
        .collect();
    assert_eq!(
        logged,
        [
            ("run_not_this_one".to_owned(), "not_active".to_owned()),
            (running, "ack".to_owned()),
        ]
    );
}

/// A plan that offers `apply_patch` and `write` but no `edit` is admitted on every host.
/// No host checks those tools under an `edit` permission: OpenCode 2 removes its own
/// built-ins as plugins, and Pi and
/// Claude Code run only the plan's tools.
#[test]
fn a_plan_with_apply_patch_and_write_but_no_edit_is_admitted() {
    let mut plan = worker_plan();
    plan["composition"]["providers"][0]["tools"] = json!([
        {"name": "apply_patch", "capabilities": ["code.edit/v1"]},
        {"name": "bash", "capabilities": ["shell.exec/v1"]},
        {"name": "read", "capabilities": ["code.read/v1"]},
        {"name": "write", "capabilities": ["code.edit/v1"]},
    ]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    let plan = plan.as_object().unwrap();
    for groups in [GROUPS, GROUPS_OPENCODE2, GROUPS_PI, GROUPS_CLAUDE_CODE] {
        if let Err(refused) = plan::PlanSpec::decode(plan, false, groups) {
            panic!("the plan was refused: {refused:?}");
        }
    }
}

/// A plan's composition lists every provider the plan names, also one that only compacts
/// the session and has no tool or system-text item of its own. Such a plan is admitted.
/// A composition that lists a provider no item names, or leaves out the provider of a
/// tool item, is refused naming `plan.composition`.
#[test]
fn a_plan_whose_compaction_provider_has_no_tool_or_text_item_is_admitted() {
    let digest = |plan: &mut Value| {
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
    };
    let refused = |plan: &Value| {
        plan::PlanSpec::decode(plan.as_object().unwrap(), true, GROUPS_OPENCODE2)
            .expect_err("the plan was admitted")
    };
    // The fixture names `aft` and `prefrontal-core`; `magic-context` only compacts.
    let mut plan = worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan["composition"]["providers"] = json!([
        plan["composition"]["providers"][0],
        {"provider": "magic-context", "tools": []},
        plan["composition"]["providers"][1],
    ]);
    digest(&mut plan);
    if let Err(refusal) = plan::PlanSpec::decode(plan.as_object().unwrap(), true, GROUPS_OPENCODE2)
    {
        panic!("the plan was refused: {refusal:?}");
    }

    // Listed, and named by no item of any kind.
    let mut unnamed = plan.clone();
    unnamed["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider": "zz-nobody", "tools": []}));
    digest(&mut unnamed);
    let refusal = refused(&unnamed);
    assert_eq!(refusal.detail.unwrap()["field"], "plan.composition");

    // A tool item whose provider the composition leaves out.
    let mut unlisted = plan.clone();
    unlisted["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    digest(&mut unlisted);
    let refusal = refused(&unlisted);
    assert_eq!(refusal.detail.unwrap()["field"], "plan.composition");
}

fn plan_with_fixture_revision(revision: u64) -> Value {
    let mut plan = worker_plan();
    plan["fixture_revision"] = json!({
        "producer": "fixture",
        "details": [{"revision": revision, "cache": null}, [true, "keep me"]]
    });
    plan
}

#[tokio::test]
async fn plan_members_unknown_on_admission_still_enter_the_stored_identity() {
    use cortexkit_role_llm_runner::send::SendRequest;

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let plan = plan_with_fixture_revision(1);
    let mut params = send("first prompt", "first");
    params["plan"] = plan.clone();
    let decoded: SendRequest = serde_json::from_value(params).unwrap();
    let params = serde_json::to_value(decoded).unwrap();
    assert_eq!(params["plan"], plan);

    f.call(&binding, "session.send", params)
        .await
        .expect("a creating send accepts the unknown plan member");
    let stored = f.runner.session(&reference).unwrap().unwrap();
    let expected = plan::identity(plan.as_object().unwrap()).unwrap();
    assert_eq!(stored.plan_identity.as_deref(), Some(expected.as_str()));

    let mut changed = send("second prompt", "second");
    changed["plan"] = plan_with_fixture_revision(2);
    let refusal = f.call(&binding, "session.send", changed).await.unwrap_err();
    assert_eq!(refusal.code, errors::PLAN_DRIFT);
}

#[tokio::test]
async fn plan_members_unknown_on_refresh_still_enter_the_stored_identity() {
    use cortexkit_role_llm_runner::session_change::RelaunchRefreshRequest;

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut first = send("first prompt", "first");
    first["plan"] = worker_plan();
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;

    let plan = plan_with_fixture_revision(1);
    let decoded: RelaunchRefreshRequest =
        serde_json::from_value(json!({"plan": plan, "policy": "immediately", "generation": 1}))
            .unwrap();
    let params = serde_json::to_value(decoded).unwrap();
    assert_eq!(params["plan"], plan);
    let reply = f
        .call(&binding, "session.refresh", params.clone())
        .await
        .expect("a refresh accepts the unknown plan member");
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let stored = f.runner.session(&reference).unwrap().unwrap();
    let pending = stored.change.pending.as_ref().unwrap();
    assert_eq!(pending.generation, 1);
    assert_eq!(
        pending.plan_identity,
        plan::identity(plan.as_object().unwrap()).unwrap()
    );
    assert_ne!(
        stored.plan_identity.as_deref(),
        Some(pending.plan_identity.as_str())
    );

    let repeat = f
        .call(&binding, "session.refresh", params.clone())
        .await
        .unwrap();
    assert_eq!(repeat, reply);
    let mut changed = params;
    changed["plan"] = plan_with_fixture_revision(2);
    let refusal = f
        .call(&binding, "session.refresh", changed)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::GENERATION_STALE);
}

#[test]
fn plan_members_known_still_have_their_own_refusals() {
    let check = |plan: &Value, cache, field| {
        let refusal =
            plan::PlanSpec::decode_with(plan.as_object().unwrap(), false, &[], cache).unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(refusal.detail.unwrap()["field"], field);
    };

    for (name, value, field) in [
        ("cache", json!({"ttl": "long"}), "plan.cache"),
        ("cache", Value::Null, "plan.cache"),
        ("turn_end_word", json!("Sent"), "plan.turn_end_word"),
        ("reply_method", json!("say"), "plan.reply_method"),
        (
            "composition_digest",
            json!("wrong"),
            "plan.composition_digest",
        ),
    ] {
        let mut plan = plan_with_fixture_revision(1);
        plan[name] = value;
        check(&plan, Default::default(), field);
    }
    let mut plan = plan_with_fixture_revision(1);
    plan["cache"] = json!({"ttl": "none", "keep_warm": "always"});
    check(
        &plan,
        cache_policy::Declared {
            group: true,
            tool_waits: false,
        },
        "plan.cache.keep_warm",
    );

    let mut plan = plan_with_fixture_revision(1);
    plan["tool_items"][0]["preset"] = Value::Null;
    check(&plan, Default::default(), "plan.tool_items[0].preset");
}

/// llm-runner `notice_keep`: the scope owner may mark its notice as carrying the person's
/// own words (`keep`). The mark is refused, naming `keep`, without `notice: true`, from
/// anyone but the owner of the route's scope, and on a runner that doesn't declare the
/// group (even `false`); a kept notice whose delivery list names `tool_result` is refused
/// naming `delivery`, since a ride belongs to the tool's part. Every refusal comes before
/// anything is written.
mod notice_keep {
    use super::*;
    use crate::runner::stand_in::binding_as;

    fn marked(prompt: &str, send_id: &str, marks: Value) -> Value {
        let mut sent = send(prompt, send_id);
        sent.as_object_mut()
            .unwrap()
            .extend(marks.as_object().unwrap().clone());
        sent
    }

    /// The session, its sends and its events: everything a refused send could write.
    fn written(f: &Fixture) -> (Value, Vec<Value>, usize) {
        let reference = owner().session_ref().unwrap();
        let (session, sends) = f
            .runner
            .store
            .read(&reference, |tx| {
                Ok((tx.session::<Value>()?.unwrap(), tx.sends()?))
            })
            .unwrap();
        let events = f
            .runner
            .store
            .events_after(&reference, None, 100_000)
            .unwrap();
        (session, sends, events.len())
    }

    /// The user entry a send wrote: as a default read, an opted-in read and raw history
    /// serve it, and its display row.
    async fn served(f: &Fixture, prompt: &str) -> [Value; 4] {
        let find = |page: Value, body: &dyn Fn(&Value) -> bool| {
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| body(entry))
                .cloned()
                .unwrap_or_else(|| panic!("no entry for {prompt}: {page}"))
        };
        let sent = |entry: &Value| entry["message"]["text"] == prompt;
        let caller = owner();
        let read = |params: Value| f.call(&caller, "session.read", params);
        let history = |params: Value| f.call(&caller, "session.history", params);
        [
            find(read(json!({"from_ordinal": 1})).await.unwrap(), &sent),
            find(
                read(json!({"from_ordinal": 1, "include_display_facts": true}))
                    .await
                    .unwrap(),
                &sent,
            ),
            find(history(json!({"limit": 50})).await.unwrap(), &sent),
            find(
                history(json!({"limit": 50, "form": "display"}))
                    .await
                    .unwrap(),
                &|entry: &Value| entry["row"]["text"] == prompt,
            )["row"]
                .clone(),
        ]
    }

    /// The owner's kept notice is stored with its marks and served beside `notice` on an
    /// opted-in read, raw history and its display row, never on a default read; the
    /// message itself is the same as an unkept notice's.
    #[tokio::test]
    async fn the_owners_kept_notice_is_served_kept() {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            marked(
                "the person's words",
                "kept",
                json!({"notice": true, "keep": true}),
            ),
        )
        .await
        .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.observe(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
        let [default, facts, history, row] = served(&f, "the person's words").await;
        assert!(default.get("keep").is_none() && default.get("notice").is_none());
        for surface in [&facts, &history, &row] {
            assert_eq!(surface["notice"], true, "{surface}");
            assert_eq!(surface["keep"], true, "{surface}");
        }
        let sends: Vec<Value> = f
            .runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx.sends())
            .unwrap();
        assert_eq!(sends[0]["marks"], json!({"notice": true, "keep": true}));
    }

    /// `keep: false` is the same as no mark: admitted without `notice` and from anyone,
    /// stored nowhere and served nowhere.
    #[tokio::test]
    async fn a_false_keep_is_no_mark() {
        let f = fixture();
        f.call(
            &owner(),
            "session.send",
            marked("ordinary", "plain", json!({"keep": false})),
        )
        .await
        .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.observe(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
        for surface in served(&f, "ordinary").await {
            assert!(surface.get("keep").is_none(), "{surface}");
            assert!(surface.get("notice").is_none(), "{surface}");
        }
        let sends: Vec<Value> = f
            .runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx.sends())
            .unwrap();
        assert!(
            sends.iter().all(|send| send.get("marks").is_none()),
            "{sends:?}"
        );
    }

    #[tokio::test]
    async fn a_keep_the_owner_may_not_give_is_refused_before_any_write() {
        let f = fixture();
        f.call(&owner(), "session.send", send("first", "first"))
            .await
            .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.observe(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
        let reference = owner().session_ref().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.senders =
                    serde_json::from_value(json!([{"module":"aft","idle_start":true}])).unwrap();
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
        f.call(&owner(), "session.head", json!({})).await.unwrap();
        let before = written(&f);
        for (binding, marks, field) in [
            // Keep needs a notice: absent, or false.
            (owner(), json!({"keep": true}), "keep"),
            (owner(), json!({"notice": false, "keep": true}), "keep"),
            // Only the owner of the route's scope keeps a notice, whatever the plan grants.
            (
                binding_as("aft"),
                json!({"notice": true, "keep": true, "delivery": ["idle_start"]}),
                "keep",
            ),
            // ...and that is checked before the delivery list.
            (
                binding_as("aft"),
                json!({"notice": true, "keep": true, "delivery": ["tool_result"]}),
                "keep",
            ),
            // A kept notice never rides a tool result.
            (
                owner(),
                json!({"notice": true, "keep": true, "delivery": ["steer", "tool_result"]}),
                "delivery",
            ),
            (
                owner(),
                json!({"notice": true, "keep": true, "delivery": ["tool_result"]}),
                "delivery",
            ),
            (
                owner(),
                json!({"notice": true, "keep": true, "delivery": "tool_result"}),
                "delivery",
            ),
            (owner(), json!({"notice": true, "keep": "yes"}), "keep"),
        ] {
            let refused = f
                .call(
                    &binding,
                    "session.send",
                    marked("words", "refused", marks.clone()),
                )
                .await
                .unwrap_err();
            assert_eq!(refused.code, errors::INVALID_PARAMS, "{marks}");
            assert_eq!(refused.detail.unwrap()["field"], field, "{marks}");
        }
        assert_eq!(written(&f), before);
    }

    /// A runner that doesn't declare `notice_keep` refuses any `keep`, even `false`.
    #[test]
    fn a_runner_without_the_group_refuses_any_keep() {
        let groups: Vec<&str> = GROUPS_OPENCODE2
            .iter()
            .copied()
            .filter(|group| *group != groups::NOTICE_KEEP)
            .collect();
        for marks in [
            json!({"keep": false}),
            json!({"notice": true, "keep": true}),
        ] {
            let refused =
                super::super::send::message_marks(&owner(), &groups, marks.as_object().unwrap())
                    .unwrap_err();
            assert_eq!(refused.detail.unwrap()["field"], "keep", "{marks}");
        }
        let kept = super::super::send::message_marks(
            &owner(),
            GROUPS_OPENCODE2,
            json!({"notice": true, "keep": true}).as_object().unwrap(),
        )
        .unwrap();
        assert!(kept.notice && kept.keep);
    }

    /// The compaction entry of the owner's kept notice carries `NoticeOrigin.keep`, which
    /// enters its digest. An owner's notice it didn't keep, on a send record written
    /// before `notice_maps` existed, maps exactly as before the mark existed: with no
    /// origin, under the same digest; a module's notice keeps its origin and digest
    /// unchanged too. The same notice accepted now names the owner, unkept.
    #[tokio::test]
    async fn a_kept_notice_reaches_compaction_and_nothing_else_moves() {
        use cortexkit_role_compaction::read::NoticeOrigin;
        let f = fixture();
        for (prompt, send_id, marks) in [
            ("kept words", "kept", json!({"notice": true, "keep": true})),
            ("plain notice", "plain", json!({"notice": true})),
            ("marked notice", "marked", json!({"notice": true})),
        ] {
            f.call(&owner(), "session.send", marked(prompt, send_id, marks))
                .await
                .unwrap();
            f.handover_finished(&owner().session_ref().unwrap()).await;
            f.observe(&owner().session_ref().unwrap()).await;
            f.host.answer(&f.host.only(), "done");
        }
        // The plain notice's record as a build before `notice_maps` wrote it.
        assert!(super::super::tests_message_marks::as_older_record(
            &f, "plain"
        ));
        let reference = owner().session_ref().unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        let entries = f
            .call(&owner(), "session.read", json!({"from_ordinal": 1}))
            .await
            .unwrap()["messages"]
            .as_array()
            .unwrap()
            .clone();
        let row = |text: &str| {
            entries
                .iter()
                .find(|entry| entry["message"]["text"] == text)
                .unwrap()["message"]
                .clone()
        };
        let (kept, plain, fresh) = (row("kept words"), row("plain notice"), row("marked notice"));
        let known = f
            .runner
            .compaction_known(
                &reference,
                &session,
                &[kept.clone(), plain.clone(), fresh.clone()],
            )
            .await
            .unwrap();
        let mid = |row: &Value| row["id"].as_str().unwrap().to_owned();
        assert_eq!(
            known.notices.get(&mid(&kept)),
            Some(&NoticeOrigin::new("prefrontal-core").with_keep(true))
        );
        assert_eq!(known.notices.get(&mid(&plain)), None, "{:?}", known.notices);
        assert_eq!(
            known.notices.get(&mid(&fresh)),
            Some(&NoticeOrigin::new("prefrontal-core"))
        );
        let mapped = |row: &Value, known: &crate::neutral::Known| {
            crate::neutral::opencode2::entries(std::slice::from_ref(row), 1, known).unwrap()[0]
                .clone()
        };
        let before = crate::neutral::Known::default();
        // The plain notice maps as it did before `keep` existed.
        assert_eq!(mapped(&plain, &known), mapped(&plain, &before));
        // The kept one's digest takes the mark in; the same origin unkept serializes
        // without it, as every origin stored before the mark did.
        let kept_entry = mapped(&kept, &known);
        let mut unkept = crate::neutral::Known::default();
        unkept
            .notices
            .insert(mid(&kept), NoticeOrigin::new("prefrontal-core"));
        let unkept_entry = mapped(&kept, &unkept);
        assert!(kept_entry.notice.as_ref().unwrap().keep);
        assert_ne!(kept_entry.digest, unkept_entry.digest);
        assert!(serde_json::to_value(unkept_entry.notice.as_ref().unwrap())
            .unwrap()
            .get("keep")
            .is_none());
    }
}

/// A send's retry identity under its `send_id` takes in its marks, with a false `notice`
/// or `keep` the same as none: a retry that flips between the two replays the first
/// answer, one that drops a true mark is refused `send_id_reuse` naming the mark, and
/// one with identical marks replays.
mod mark_retries {
    use super::*;

    fn with(send_id: &str, marks: Value) -> Value {
        let mut sent = send("marked words", send_id);
        sent.as_object_mut()
            .unwrap()
            .extend(marks.as_object().unwrap().clone());
        sent
    }

    #[tokio::test]
    async fn a_notice_re_sent_without_its_notice_is_refused_naming_notice() {
        let f = fixture();
        f.call(&owner(), "session.send", with("n", json!({"notice": true})))
            .await
            .unwrap();
        let refused = f
            .call(&owner(), "session.send", with("n", json!({})))
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::SEND_ID_REUSE, "{refused:?}");
        assert_eq!(refused.detail.unwrap()["field"], "notice");
    }

    #[tokio::test]
    async fn a_false_mark_and_no_mark_are_the_same_send() {
        for (first, retry) in [
            (json!({"notice": false}), json!({})),
            (json!({}), json!({"notice": false})),
            (json!({"keep": false}), json!({})),
            (
                json!({"notice": true}),
                json!({"notice": true, "keep": false}),
            ),
        ] {
            let f = fixture();
            let answer = f
                .call(&owner(), "session.send", with("f", first.clone()))
                .await
                .unwrap();
            let again = f
                .call(&owner(), "session.send", with("f", retry.clone()))
                .await
                .unwrap_or_else(|refusal| panic!("{first} then {retry}: {refusal:?}"));
            assert_eq!(again["run_id"], answer["run_id"], "{first} then {retry}");
        }
    }

    #[tokio::test]
    async fn identical_marks_replay() {
        let f = fixture();
        let marks = json!({"notice": true, "keep": true});
        let answer = f
            .call(&owner(), "session.send", with("same", marks.clone()))
            .await
            .unwrap();
        let again = f
            .call(&owner(), "session.send", with("same", marks))
            .await
            .unwrap();
        assert_eq!(again["run_id"], answer["run_id"]);
    }
}

/// A request that can't be stored for lack of room says so. Any other failure of the store stays
/// one that may pass by itself.
#[test]
fn a_refusal_names_a_full_disk() {
    use cortexkit_store::StoreError;
    use std::io;
    let sqlite = |code| {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), Some("no room".into()))
    };
    let full: [crate::Error; 5] = [
        sqlite(rusqlite::ffi::SQLITE_FULL).into(),
        rusqlite::Error::ToSqlConversionFailure(Box::new(sqlite(rusqlite::ffi::SQLITE_FULL)))
            .into(),
        StoreError::StorageFull("no room".into()).into(),
        StoreError::Io(io::ErrorKind::StorageFull.into()).into(),
        io::Error::from(io::ErrorKind::StorageFull).into(),
    ];
    for error in full {
        let refusal = Refusal::from(error);
        assert_eq!(refusal.code, "transient");
        assert_eq!(
            refusal.message,
            "This computer's disk is full. Free some space, then try again."
        );
        assert_eq!(refusal.detail, Some(json!({"cause": "disk_full"})));
    }
    let other: [crate::Error; 4] = [
        sqlite(rusqlite::ffi::SQLITE_BUSY).into(),
        sqlite(rusqlite::ffi::SQLITE_CORRUPT_INDEX).into(),
        StoreError::Damaged("database or disk is full".into()).into(),
        StoreError::Io(io::ErrorKind::TimedOut.into()).into(),
    ];
    for error in other {
        let message = error.to_string();
        let refusal = Refusal::from(error);
        assert_eq!((refusal.code.as_str(), refusal.detail), ("transient", None));
        assert_eq!(refusal.message, message);
    }
}
