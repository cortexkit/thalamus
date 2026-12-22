//! Antigravity: replies the agent stores and never sends again. It throws a reply away that
//! ran past the output limit, tells the model so in an item of its own and asks once more; a
//! reply cut by a stop stays behind in the same way.
use super::*;

/// The turns after such replies run, before and after a view and a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_reply_it_threw_away() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let rig = Rig::new();
    let mut module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});

    for (id, prompt) in [
        ("first", "ANTIGRAVITY_TOOL_CASE one"),
        ("long", "ANTIGRAVITY_TOO_LONG"),
        ("after-long", "ANTIGRAVITY_AFTER_LONG"),
    ] {
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
    }
    let sent = planners_from(&rig, 0);
    let again = &sent[sent.len() - 2]["contents"];
    let note = again.as_array().unwrap().last().unwrap();
    assert!(
        note["parts"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Error: A response attempt was discarded"),
        "{again}"
    );

    // Readers get neither the reply nor a gap in the numbers where it was.
    for method in ["session.history", "session.read"] {
        let params = match method {
            "session.read" => json!({"from_ordinal": 1, "limit": 50}),
            _ => json!({}),
        };
        let read = module.call(&binding, method, params).await.to_string();
        assert!(read.contains("ANTIGRAVITY_TOO_LONG"), "{method}: {read}");
        assert!(!read.contains("An endless answer"), "{method}: {read}");
    }
    let stored = module
        .runner
        .stored_entries_before(&binding.session_ref().unwrap(), None, 50)
        .unwrap();
    let mut ordinals: Vec<_> = stored.entries.iter().map(|entry| entry.ordinal).collect();
    ordinals.sort_unstable();
    assert_eq!(ordinals, (1..=ordinals.len() as u64).collect::<Vec<_>>());

    // A reply stopped in the middle of its text.
    let stopped = module
        .start_run_planned(&binding, "stopped", "ANTIGRAVITY_HOLD", managed.clone())
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !rig.out.join("held").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reply never started");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cancel = module
        .call(&binding, "run.cancel", json!({"run_id": stopped}))
        .await;
    assert_eq!(cancel, "ack");
    let status = settle(&module.runner, &binding, &stopped, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    std::fs::write(rig.out.join("release"), "").unwrap();

    for (at, id) in ["second", "third", "fourth"].into_iter().enumerate() {
        match at {
            1 => {
                let view = View::seal(
                    1,
                    vec![Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "head-1",
                                Role::User,
                                vec!["HEAD_SUMMARY".into()],
                            ),
                        },
                    )],
                );
                let accepted = module
                    .call(
                        &provider(&binding),
                        "session.apply_view",
                        json!({"view": view}),
                    )
                    .await;
                assert_eq!(accepted["answer"], "accepted", "{accepted}");
            }
            2 => {
                module.stop().await;
                module = rig.start().await;
                crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
            }
            _ => {}
        }
        let from = rig.requests().len();
        let run = module
            .start_run_planned(&binding, id, &format!("ANTIGRAVITY_{id}"), managed.clone())
            .await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let request = planners_from(&rig, from)[0]["contents"].to_string();
        assert!(!request.contains("An endless answer"), "{id}: {request}");
        assert!(!request.contains("Held partial"), "{id}: {request}");
        assert_eq!(
            request.matches("A response attempt was discarded").count(),
            1,
            "{id}: {request}"
        );
    }
    module.stop().await;
}
