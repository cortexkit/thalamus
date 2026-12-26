//! A chat that is released or expires: what is erased, and what stays.
use super::*;

fn folder_of(module: &Module, owner: &Binding) -> PathBuf {
    module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap()
        .folder
        .clone()
}

/// The billing rows of every Antigravity session.
fn billed(module: &Module) -> i64 {
    module
        .payer()
        .store()
        .with_read(|db| {
            db.query_row(
                "SELECT count(*) FROM payer_record WHERE harness=?1",
                [HARNESS],
                |row| row.get(0),
            )
        })
        .unwrap()
}

/// The owner releases a chat while a turn runs. Nothing is erased until the turn is over;
/// then the agent's files and the saved copy of its steps go, without another call. The
/// billing rows stay, and the name can be used again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_released_chat_leaves_only_its_billing() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let policy = json!({"keep": {"days": 30}, "archive_after_days": 0, "backup": false, "request_dumps": false});
    let first = module
        .start_run_with(
            &owner,
            json!({"send_id": "first", "prompt": PROMPT, "plan": plan(), "retention_policy": policy,
                "model": {"provider": "google", "model": AGENT_MODEL}}),
        )
        .await;
    settle(&module.runner, &owner, &first, 45).await;
    // The agent's next start saves the steps it may empty from then on.
    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    let held = module
        .start_run(&owner, "held", "ANTIGRAVITY_HOLD please")
        .await;
    rig.held().await;
    let folder = folder_of(&module, &owner);
    let kept = || {
        std::fs::read_dir(&folder).unwrap().any(|file| {
            file.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("kept-steps-")
        })
    };
    assert!(kept(), "no saved steps in {}", folder.display());

    let head = module.call(&owner, "session.head", json!({})).await;
    assert_eq!(head["retention_policy"], policy, "{head}");
    let mut expect = json!({"incarnation": head["incarnation"],
        "history_version": head["history_version"]});
    if let Some(last) = head.get("last_ordinal") {
        expect["last_ordinal"] = last.clone();
    }
    let busy = refused(
        &module,
        &owner,
        "session.release",
        json!({ "expect": expect }),
    )
    .await;
    assert_eq!(busy.code, "run_active", "{busy:?}");
    let phone = as_module(&owner, PHONE);
    let refusal = refused(&module, &phone, "session.release", json!({})).await;
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");

    let answer = module.call(&owner, "session.release", json!({})).await;
    assert_eq!(answer, json!({"state": "pending"}));
    let late = refused(
        &module,
        &owner,
        "session.send",
        json!({"send_id": "late", "prompt": "Too late."}),
    )
    .await;
    assert_eq!(late.code, "session_released", "{late:?}");
    let status = module
        .call(&owner, "run.status", json!({"run_id": held}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(kept());
    std::fs::write(rig.out.join("release"), "").unwrap();
    until("the chat's folder is erased", async || {
        (!folder.exists()).then_some(())
    })
    .await;
    // Two steps with a tool call and the held one; the titles the agent asks for count too.
    assert!(billed(&module) >= 3, "billing rows went with the chat");
    let answer = module.call(&owner, "session.release", json!({})).await;
    assert_eq!(answer, json!({"state": "absent"}));

    let again = module.start_run(&owner, "again", "ANTIGRAVITY_AGAIN").await;
    let status = settle(&module.runner, &owner, &again, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        items(planners_from(&rig, 0).last().unwrap()),
        ["user: ANTIGRAVITY_AGAIN"]
    );
    module.stop().await;
}

/// A chat kept for a second is erased a second after its run, and says since when it is
/// gone. A chat that was moved here lives under its conversation's id; erasing it leaves
/// nothing of it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_expired_and_moved_chats_leave_no_files() {
    use std::io::{Seek, Write};
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run_with(
            &owner,
            json!({"send_id": "brief", "prompt": PROMPT, "plan": plan(), "retention": 1,
                "model": {"provider": "google", "model": AGENT_MODEL}}),
        )
        .await;
    let folder = folder_of(&module, &owner);
    assert!(folder.is_dir());
    let expired = until("the chat expires", async || {
        module.runner.sweep().await;
        let request = json!({"method": "session.head", "params": {}}).to_string();
        Box::pin(module.runner.dispatch(&owner, request.as_bytes()))
            .await
            .err()
            .filter(|refusal| refusal.code == "expired")
    })
    .await;
    assert!(
        expired.detail.as_ref().unwrap()["expired_at_ms"].is_u64(),
        "{expired:?} {run}"
    );
    until("the expired chat's folder is erased", async || {
        module.runner.sweep().await;
        (!folder.exists()).then_some(())
    })
    .await;

    let id = Uuid::new_v4();
    let mut steps = tempfile::tempfile().unwrap();
    let step = crate::runner::move_hosts::AntigravityStep::Prompt {
        text: "Words from the other harness.".into(),
        media: Vec::new(),
        at_ms: 1_700_000_000_000,
    };
    writeln!(steps, "{}", serde_json::to_string(&step).unwrap()).unwrap();
    steps.rewind().unwrap();
    let model = OpenModel {
        provider: "google".into(),
        id: AGENT_MODEL.into(),
    };
    module.host.publish_moved(id, &model, steps).await.unwrap();
    let moved = module.host.root.join(id.to_string());
    assert!(moved.is_dir());
    let launch: Launch = serde_json::from_value(json!({
        "project_root": "/p", "open_id": Uuid::new_v4()
    }))
    .unwrap();
    let operator_copy = module
        .host
        .root
        .join(format!("{}.set-aside-20260101T000000Z", launch.open_id));
    let move_copy = module
        .host
        .root
        .join(format!("{id}.set-aside-20260101T000000Z-move"));
    for folder in [&operator_copy, &move_copy] {
        std::fs::create_dir(folder).unwrap();
    }
    assert!(
        module
            .host
            .delete_recorded("moved", &SessionId(id.to_string()), &launch)
            .await
    );
    assert!(!moved.exists(), "the moved chat is still on disk");
    assert!(!operator_copy.exists());
    assert!(!move_copy.exists());
    module.stop().await;
}
