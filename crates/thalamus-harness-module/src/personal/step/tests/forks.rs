use super::*;

const FORKS: &str = "compaction-forks/v1";

impl Fixture {
    async fn fork_at(&self, child: &str, parent: &str, mid: &str, inclusive: bool) -> Asked {
        let boundary =
            json!({"type": if inclusive { "through" } else { "before" }, "messageID": mid});
        self.app
            .execute(
                "INSERT INTO session_v2(id,directory,parent_id,fork_session_id,fork_boundary,revert,version)
                 VALUES (?1,'/place',NULL,?2,?3,NULL,'2.6.7')",
                params![child, parent, boundary.to_string()],
            )
            .unwrap();
        self.app
            .execute(
                "INSERT INTO session_message(id,session_id,type,seq,data)
             SELECT ?1 || '_' || id,?1,type,seq,data FROM session_message
             WHERE session_id=?2 AND seq < (SELECT seq FROM session_message WHERE id=?3) + ?4",
                params![child, parent, mid, inclusive],
            )
            .unwrap();
        let database = self._home.path().join("opencode.db");
        let session = format!("own-store-{child}");
        let reference = crate::runner::route_session_ref("opencode2", &session);
        let scope = crate::management::SessionScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: crate::MODULE_ID.into(),
            },
            scope_ref: session.clone(),
            epoch: 1,
            project_id: None,
        };
        self.opened
            .runner
            .admit_personal_chat(PersonalChat {
                harness: "opencode2",
                id: child,
                session: &session,
                folder: "/place",
                content: Some(ContentLocator::PersonOpencode2 {
                    database: database.clone(),
                    blobs: self._home.path().join("blobs"),
                    session: child.into(),
                }),
                head: true,
                scope,
                plan: json!({"tool_items": [], "system_text_items": []}),
                provider_order: &[],
                renew: false,
            })
            .await
            .unwrap();
        self.manage_ref(&reference);
        self.opened
            .apps
            .asked(&session, reference, || {
                Ok(Live::new(Store::OpenCode(
                    OpenCodeStore::open(&database)?.chat(child),
                )))
            })
            .unwrap()
    }

    async fn view_origin(&self, through: &str, newest: &str) {
        self.managed();
        self.step(newest, json!({})).await.unwrap();
        assert_eq!(
            self.hand_over(view(1, Some(through))).await["answer"],
            "accepted"
        );
        self.step(newest, json!({})).await.unwrap();
    }

    fn child_setups(&self, child: &str) -> Vec<Value> {
        let session = format!("own-store-{child}");
        self.mc
            .calls_to("compaction.setup")
            .into_iter()
            .filter(|call| call["session"] == session)
            .collect()
    }
}

async fn ask_step(asked: &Asked) -> Value {
    asked.clone().answer("/own/step", json!({"wait_ms":20_000,"provider":"probe","model":"small","context":200_000,"output":8_000})).await.unwrap()
}

async fn wait_for_proof(asked: &Asked) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while asked
            .live
            .fork_check_running
            .load(std::sync::atomic::Ordering::Acquire)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn run(asked: &Asked) -> Value {
    let first = ask_step(asked).await;
    if first["history"] == "app" {
        wait_for_proof(asked).await;
        return ask_step(asked).await;
    }
    first
}

fn shared(f: &Fixture, child: &str) -> Value {
    let setups = f.child_setups(child);
    assert_eq!(setups.len(), 1, "{setups:?}");
    setups[0]["params"]["forked_from"].clone()
}

#[tokio::test]
async fn personal_fork_respects_its_boundary_and_stops_before_different_content() {
    let f = Fixture::new().await;
    f.mc.provides.lock().unwrap().push(FORKS.into());
    f.user("msg_1", "This is shared.");
    f.reply("msg_2", "This word is shared.");
    f.user("msg_3", "This is newer.");
    f.reply("msg_4", "This is newest.");
    f.view_origin("msg_2", "msg_4").await;

    let after_cut = f.fork_at("after", "ses_1", "msg_3", true).await;
    run(&after_cut).await;
    let through = shared(&f, "after");
    assert_eq!(through["session"], SESSION);
    assert_eq!(through["origin_mid"], "msg_2");
    assert_eq!(through["through"]["mid"], "after_msg_2");
    assert_eq!(through["through"]["ordinal"], 2);

    let before_cut = f.fork_at("before", "ses_1", "msg_2", false).await;
    run(&before_cut).await;
    assert_eq!(shared(&f, "before")["origin_mid"], "msg_1");

    let first = f.fork_at("first", "ses_1", "msg_1", true).await;
    run(&first).await;
    assert_eq!(shared(&f, "first")["through"]["ordinal"], 1);

    let different = f.fork_at("different", "ses_1", "msg_3", true).await;
    f.app
        .execute(
            "UPDATE session_message SET data=?1 WHERE id='different_msg_2'",
            [reply("This word is different.", true).to_string()],
        )
        .unwrap();
    run(&different).await;
    assert_eq!(shared(&f, "different")["origin_mid"], "msg_1");

    let subfork = f.fork_at("nested", "after", "after_msg_2", true).await;
    let mut mc = crate::runner::stand_in::binding_as("magic-context");
    mc.identity = subc_protocol::BindIdentity::new("opencode2", "own-store-after");
    f.opened
        .runner
        .compaction_serve(
            &mc,
            "session.apply_view",
            json!({"view":view(1, Some("after_msg_2"))}),
        )
        .await
        .unwrap();
    run(&subfork).await;
    assert_eq!(shared(&f, "nested")["session"], "own-store-after");
    assert_eq!(shared(&f, "nested")["origin_mid"], "after_msg_2");
}

#[tokio::test]
async fn personal_fork_only_names_origin_while_initializing_a_capable_provider() {
    let f = Fixture::new().await;
    f.user("msg_1", "Origin.");
    f.reply("msg_2", "Yes.");
    f.user("msg_3", "Next.");
    f.view_origin("msg_2", "msg_3").await;
    let no_cap = f.fork_at("old", "ses_1", "msg_3", true).await;
    run(&no_cap).await;
    assert!(shared(&f, "old").is_null());

    f.mc.provides.lock().unwrap().push(FORKS.into());
    let child = f.fork_at("new", "ses_1", "msg_3", true).await;
    run(&child).await;
    assert_eq!(shared(&f, "new")["origin_mid"], "msg_2");
    let mut mc = crate::runner::stand_in::binding_as("magic-context");
    mc.identity = subc_protocol::BindIdentity::new("opencode2", "own-store-new");
    let accepted = child
        .runner
        .compaction_serve(
            &mc,
            "session.apply_view",
            json!({"view":view(1, Some("new_msg_2"))}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["answer"], "accepted");
    assert_eq!(run(&child).await["view_version"], 1);

    let record = child.runner.session(&child.reference).unwrap().unwrap();
    let facts = child
        .runner
        .compaction_facts(&record)
        .await
        .unwrap()
        .unwrap();
    let provider = child.runner.compaction_route(&record, &facts).unwrap();
    let (entries, _) = child
        .runner
        .compaction_entries(&child.reference, &record)
        .await
        .unwrap();
    child
        .runner
        .compaction()
        .unwrap()
        .sessions
        .setup(
            &child.reference,
            &facts,
            provider.as_ref(),
            &entries,
            crate::now().0,
        )
        .await
        .unwrap();
    let setups = f.child_setups("new");
    assert_eq!(setups.len(), 2);
    assert!(setups[1]["params"].get("forked_from").is_none());
}

#[tokio::test]
async fn personal_fork_continues_the_moved_floor_and_never_uses_an_undone_or_deleted_row() {
    let f = Fixture::new().await;
    f.mc.provides.lock().unwrap().push(FORKS.into());
    let compacting = f.opened.runner.compaction().unwrap();
    let store = compacting.sessions.store_for_test();
    let mut state = store.load(&f.asked.reference).unwrap();
    Arc::make_mut(&mut state.views).import_tag_floor = Some(700);
    store.put(&f.asked.reference, &state).unwrap();
    f.user("msg_1", "Origin.");
    f.reply("msg_2", "Yes.");
    f.user("msg_3", "Next.");
    f.view_origin("msg_2", "msg_3").await;
    let moved = f.fork_at("moved", "ses_1", "msg_3", true).await;
    let plan = run(&moved).await;
    assert_eq!(
        planned(&plan["plan"]),
        [
            ("moved_msg_1".into(), vec![701]),
            ("moved_msg_2".into(), vec![702]),
            ("moved_msg_3".into(), vec![703])
        ]
    );
    assert_eq!(shared(&f, "moved")["origin_mid"], "msg_2");

    let undone = f.fork_at("undone", "ses_1", "msg_3", true).await;
    let deleted = f.fork_at("deleted", "ses_1", "msg_3", true).await;
    f.app
        .execute(
            "DELETE FROM session_message WHERE id IN ('msg_2','msg_3')",
            [],
        )
        .unwrap();
    run(&undone).await;
    assert_eq!(shared(&f, "undone")["origin_mid"], "msg_1");
    f.app
        .execute("DELETE FROM session_v2 WHERE id='ses_1'", [])
        .unwrap();
    run(&deleted).await;
    assert!(shared(&f, "deleted").is_null());
}

#[tokio::test]
async fn personal_fork_walk_reads_only_the_reusable_prefix() {
    let f = Fixture::new().await;
    f.mc.provides.lock().unwrap().push(FORKS.into());
    f.app.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1001)
         INSERT INTO session_message(id,session_id,type,seq,data)
         SELECT printf('p%06d',i),'ses_1','user',i,json_object('text','a message','time',json_object('created',1)) FROM n;",
    ).unwrap();
    f.view_origin("p001000", "p001001").await;
    let fork = f.fork_at("long", "ses_1", "p001001", true).await;
    intake::bring_in(
        &fork.runner,
        &fork.db,
        &fork.reference,
        &fork.live,
        None,
        Instant::now() + Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert_eq!(ask_step(&fork).await["history"], "app");
    assert!(
        f.child_setups("long").is_empty(),
        "the first request must not wait for the comparison"
    );
    wait_for_proof(&fork).await;
    ask_step(&fork).await;
    assert_eq!(shared(&f, "long")["through"]["ordinal"], 1_000);

    f.app.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1002) UNION ALL SELECT i+1 FROM n WHERE i<100000)
         INSERT INTO session_message(id,session_id,type,seq,data)
         SELECT printf('%s-extra-%d',s.id,i),s.id,'user',i,json_object('text','not shared','time',json_object('created',1)) FROM n CROSS JOIN session_v2 s;",
    ).unwrap();
    let began = std::time::Instant::now();
    let checked = fork
        .runner
        .personal_fork_prefix(&fork.reference, &f.asked.reference, None)
        .await
        .unwrap();
    eprintln!(
        "personal fork: {} rows for 1000 shared messages in {:?}",
        checked.rows,
        began.elapsed()
    );
    assert_eq!(checked.rows, 2_000);
    assert_eq!(checked.proof.unwrap().through.ordinal, 1_000);
}

#[tokio::test]
async fn personal_side_fork_waits_for_a_second_request_but_missing_or_bad_metadata_does_not() {
    let f = Fixture::new().await;
    f.mc.provides.lock().unwrap().push(FORKS.into());
    f.user("msg_1", "Origin.");
    f.reply("msg_2", "Yes.");
    f.user("msg_3", "Next.");
    f.view_origin("msg_2", "msg_3").await;
    let unmarked = f.fork_at("unmarked", "ses_1", "msg_3", true).await;
    run(&unmarked).await;
    assert_eq!(shared(&f, "unmarked")["origin_mid"], "msg_2");

    f.app
        .execute_batch("ALTER TABLE session_v2 ADD COLUMN metadata TEXT;")
        .unwrap();
    let bad = f.fork_at("bad", "ses_1", "msg_3", true).await;
    let side = f.fork_at("side", "ses_1", "msg_3", true).await;
    f.app.execute_batch("UPDATE session_v2 SET metadata='not json' WHERE id='bad';
        UPDATE session_v2 SET metadata=json_object('$opencode_experimental_side',json('true')) WHERE id='side';").unwrap();
    run(&bad).await;
    assert_eq!(shared(&f, "bad")["origin_mid"], "msg_2");

    let ask = |request| {
        side.clone().answer("/own/step", json!({
        "request":request,"wait_ms":20_000,"provider":"probe","model":"small","context":200_000,"output":8_000,
    }))
    };
    assert_eq!(ask("first").await.unwrap()["history"], "app");
    wait_for_proof(&side).await;
    assert_eq!(ask("first").await.unwrap()["history"], "app");
    assert!(f.child_setups("side").is_empty());
    ask("second").await.unwrap();
    assert_eq!(shared(&f, "side")["origin_mid"], "msg_2");
}

#[tokio::test]
async fn personal_pi_fork_resolves_its_parent_file_and_keeps_shared_ids() {
    let f = PiFixture::new().await;
    f.managed();
    f.mc.provides.lock().unwrap().push(FORKS.into());
    f.header();
    f.user("a1", None, "Origin.");
    f.reply("a2", "a1", "Yes.");
    f.user("a3", Some("a2"), "Next.");
    f.step("a3", json!({})).await.unwrap();
    assert_eq!(f.hand_over(view(1, Some("a2"))).await["answer"], "accepted");

    let origin = f.home.path().join("chat.jsonl").canonicalize().unwrap();
    f.opened.apps.db().with_conn_fenced(|conn| conn.execute(
        "INSERT INTO personal_app_chat(session,harness,last_used_ms,file,temporary) VALUES(?1,'pi',0,?2,0)",
        params![SESSION, origin.to_str().unwrap()],
    )).unwrap();
    let copy = f.home.path().join("copy.jsonl");
    let header = json!({"type":"session","version":3,"id":"copy","timestamp":"2026-12-29T10:00:00.000Z","cwd":"/place","parentSession":origin});
    let journal = std::fs::read_to_string(origin).unwrap();
    let (_, entries) = journal.split_once('\n').unwrap();
    std::fs::write(&copy, format!("{header}\n{entries}")).unwrap();
    let own = "own-store-copy";
    let reference = crate::runner::route_session_ref("pi", own);
    f.opened
        .runner
        .admit_personal_chat(PersonalChat {
            harness: "pi",
            id: "copy",
            session: own,
            folder: "/place",
            content: Some(ContentLocator::Pi {
                file: copy.clone(),
                session: "copy".into(),
            }),
            head: true,
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: crate::MODULE_ID.into(),
                },
                scope_ref: own.into(),
                epoch: 1,
                project_id: None,
            },
            plan: json!({"tool_items": [], "system_text_items": []}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
    f.manage_ref(&reference);
    let asked = f
        .opened
        .apps
        .asked(own, reference, || {
            Ok(Live::new(Store::Pi(PiChat::new(&copy, "copy"))))
        })
        .unwrap();
    assert_eq!(ask_step(&asked).await["history"], "app");
    assert!(!f
        .mc
        .calls_to("compaction.setup")
        .iter()
        .any(|call| call["session"] == own));
    wait_for_proof(&asked).await;
    ask_step(&asked).await;
    let setups = f.mc.calls_to("compaction.setup");
    let setup = setups.iter().find(|call| call["session"] == own).unwrap();
    let origin = &setup["params"]["forked_from"];
    assert_eq!(origin["session"], SESSION);
    assert_eq!(origin["origin_mid"], "a2");
    assert_eq!(origin["through"]["mid"], "a2");
}
