use super::*;
use cortexkit_role_compaction::ops::SESSION_ENTRIES;

const SESSION: &str = "omitted-parts-test";

struct Capability(bool);

struct RefusesDeclaringSetup;

#[async_trait]
impl Route for RefusesDeclaringSetup {
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        Capability(true).provides(capability).await
    }

    async fn call(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        Err(CallError::Refused(
            cortexkit_role_compaction::wire::Refusal::new(
                "invalid_params",
                "provider refused Setup",
                None,
            ),
        ))
    }
}

#[async_trait]
impl Route for Capability {
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        Ok(self.0 && capability == cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES)
    }

    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(call["method"], "compaction.setup");
        Ok(br#"{"answer":"ready"}"#.to_vec())
    }
}

fn rows(status: &str) -> Vec<Value> {
    vec![
        json!({"type":"user", "id":"ask", "time":{"created":1}, "text":"Check the sample."}),
        json!({"type":"assistant", "id":"reply", "time":{"created":2}, "content":[
            {"type":"text","text":"I can check."},
            {"type":"tool","id":"pending","name":"read","state":{
                "status":status,"error":{"type":"interrupted","message":"Interrupted"},"input":{"path":"example.txt"}
            }}
        ]}),
        json!({"type":"user", "id":"queued", "time":{"created":3}, "text":"Use the sample instead."}),
    ]
}

fn mapped(compaction: &Compaction, rows: &[Value]) -> Vec<Entry> {
    let mut entries = opencode2::entries(
        rows,
        1,
        &Known {
            omitted: compaction.recorded_omissions(SESSION, &["reply"]).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    number(0, &mut entries);
    entries
}

async fn setup(compaction: &Compaction, route: &dyn Route, entries: &[Entry]) {
    let staged = compaction
        .stage_omitted_setup(SESSION, route, 1, true)
        .await
        .unwrap();
    let outcome = compaction
        .setup(SESSION, &facts(), route, entries, 1)
        .await
        .unwrap();
    assert_eq!(outcome, crate::neutral::provider::SetupOutcome::Ready);
    drop(staged);
}

async fn page(compaction: &Compaction, entries: &[Entry]) -> Value {
    compaction
        .serve(
            SESSION,
            &facts(),
            "magic-context",
            SESSION_ENTRIES,
            json!({"select":{"by":"after"},"detail":"full"}),
            entries,
            None,
        )
        .await
        .unwrap()
        .unwrap()
}

async fn decide(compaction: &Compaction, rows: &[Value]) -> (Vec<Entry>, (bool, bool)) {
    let mut entries = mapped(compaction, rows);
    let changed = compaction
        .decide_omissions(
            SESSION,
            &[("reply", &rows[1])].into(),
            &std::collections::HashSet::new(),
            &mut entries,
            None,
            None,
        )
        .await
        .unwrap();
    (entries, changed)
}

#[tokio::test]
async fn omission_settlement_resends_from_the_changed_reply_with_recounted_tags() {
    let (_dir, compaction) = compaction();
    setup(&compaction, &Capability(true), &[]).await;
    let before = mapped(&compaction, &rows("running"));
    let route = Provider::default().answer("compaction.notice", vec![json!({"answer":"received"})]);
    assert_eq!(
        compaction
            .send_notice(SESSION, &facts(), &route, &before)
            .await
            .unwrap(),
        super::super::After::Idle
    );
    assert_eq!(before[1].parts[1].tag, Some(3));
    assert_eq!(before[2].parts[0].tag, Some(4));
    let (after, changed) = decide(&compaction, &rows("error")).await;
    assert_eq!(changed, (true, true));
    compaction
        .send_notice(SESSION, &facts(), &route, &after)
        .await
        .unwrap();
    let notice = &route.calls("compaction.notice")[1];
    // The settlement example in the contract resends the reply, then the
    // queued entry. The tool loses tag 3 and the queued entry takes it.
    assert_eq!(notice["seq"], 2);
    assert_eq!(
        notice["events"],
        json!([{"event":"transcript_changed","from_ordinal":2}])
    );
    assert_eq!(notice["entries"].as_array().unwrap().len(), 2);
    assert_eq!(notice["entries"][0]["mid"], "reply");
    let tool = &notice["entries"][0]["parts"][1];
    assert_eq!(tool["status"], "error");
    assert_eq!(tool["omitted"], true);
    assert!(tool.get("tag").is_none() && tool.get("tokens").is_none());
    assert_eq!(notice["entries"][1]["mid"], "queued");
    assert_eq!(notice["entries"][1]["parts"][0]["tag"], 3);
    assert_eq!(notice["newest"]["digest"], notice["entries"][1]["digest"]);
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "reply".into(),
                part: Some("1".into()),
            },
        )],
    );
    let refusal = compaction
        .serve(
            SESSION,
            &facts(),
            "magic-context",
            "session.apply_view",
            json!({"view":view}),
            &after,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        refusal["refusal"],
        json!({"code":"omitted_part","mid":"reply","part":"1"})
    );
    assert_eq!(decide(&compaction, &rows("error")).await.1, (false, false));
}

#[tokio::test]
async fn an_omission_survives_restart_and_a_setup_without_the_declaration() {
    let (_dir, store, compaction) = counted();
    setup(&compaction, &Capability(true), &[]).await;
    let (omitted, _) = decide(&compaction, &rows("error")).await;
    assert!(omitted[1].parts[1].omitted);
    compaction.record_numbers(SESSION, 2, &omitted).unwrap();
    drop(compaction);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    let recorded = mapped(&compaction, &rows("completed"));
    assert!(recorded[1].parts[1].omitted);
    assert_eq!(recorded[2].parts[0].tag, Some(3));
    setup(&compaction, &Capability(false), &recorded).await;
    let plan = crate::neutral::plan::host_plan(
        &recorded,
        None,
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &facts().rules(),
        None,
    )
    .unwrap();
    assert_eq!(plan.last_tag, 3);
    let page = page(&compaction, &recorded).await;
    assert_eq!(page["entries"][1]["parts"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][2]["parts"][0]["tag"], 3);
    assert_ne!(page["entries"][1]["digest"], json!(recorded[1].digest));
}

#[tokio::test]
async fn an_undeclared_or_rendered_tool_keeps_its_number() {
    let (_dir, compaction) = compaction();
    setup(&compaction, &Capability(false), &[]).await;
    let legacy = mapped(&compaction, &rows("error"));
    let (entries, changed) = decide(&compaction, &rows("error")).await;
    assert_eq!(changed, (false, false));
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        serde_json::to_vec(&entries).unwrap()
    );
    setup(&compaction, &Capability(true), &entries).await;
    assert_eq!(decide(&compaction, &rows("error")).await.1, (false, false));

    let (_dir, fresh) = super::compaction();
    setup(&fresh, &Capability(true), &[]).await;
    // Only the later part was rendered, so its number still cannot move.
    fresh.record_numbers(SESSION, 1, &legacy[2..]).unwrap();
    let (retained, changed) = decide(&fresh, &rows("error")).await;
    assert_eq!(changed, (false, false));
    assert_eq!(retained[1].parts[1].tag, Some(3));
    assert_eq!(retained[2].parts[0].tag, Some(4));
}

#[tokio::test]
async fn a_refused_declaring_setup_does_not_undo_its_transcript_numbers() {
    let (_dir, compaction) = compaction();
    let refused = RefusesDeclaringSetup;
    let staged = compaction
        .stage_omitted_setup(SESSION, &refused, 1, true)
        .await
        .unwrap();
    let (before, _) = decide(&compaction, &rows("error")).await;
    assert!(before[1].parts[1].omitted);
    assert_eq!(before[2].parts[0].tag, Some(3));
    let during_setup = page(&compaction, &before).await;
    assert_eq!(during_setup["entries"][1]["parts"][1]["omitted"], true);
    assert_eq!(during_setup["entries"][2]["parts"][0]["tag"], 3);
    assert!(matches!(
        compaction
            .setup(SESSION, &facts(), &refused, &before, 1)
            .await
            .unwrap(),
        crate::neutral::provider::SetupOutcome::Refused(_)
    ));
    drop(staged);
    assert!(!compaction.has_omitted_declaration(SESSION));
    let render = mapped(&compaction, &rows("error"));
    assert_eq!(render, before);
    let plan = crate::neutral::plan::host_plan(
        &render,
        None,
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &facts().rules(),
        None,
    )
    .unwrap();
    assert_eq!(plan.last_tag, 3);
    compaction.record_numbers(SESSION, 2, &render).unwrap();
    setup(&compaction, &Capability(false), &render).await;
    let projected = page(&compaction, &render).await;
    assert_eq!(
        projected["entries"][1]["parts"].as_array().unwrap().len(),
        1
    );
    assert_eq!(projected["entries"][2]["parts"][0]["tag"], 3);
}
