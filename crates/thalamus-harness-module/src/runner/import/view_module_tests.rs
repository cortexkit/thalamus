//! A runner import-view test whose Pi import reads the Pi host's journal through the
//! module's move host operations, which the runner crate's own tests don't have.
use crate::runner::host::PI;
use crate::runner::import::view::tests::{native_for, start, view, InstalledChat};
use cortexkit_role_compaction::view::{Edit, EditOp};
use serde_json::json;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn import_view_pi_start_gates_sends_and_applies_the_cut_before_adoption() {
    crate::runner_assembly::use_for_stand_in();
    let chat = InstalledChat::new(PI);
    chat.f
        .host
        .forbid_history_reads
        .store(true, Ordering::SeqCst);
    let mc = std::sync::Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&chat.f.runner, &chat.f.store, &mc);
    let spec = start("claude-sonnet-5", true);
    let adoption = json!({"send_id":"adopt","plan":spec["plan"]});
    let send = json!({"send_id":"early","prompt":"not yet"});
    let mut other = chat.binding.clone();
    other.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "aft".into(),
    });
    for (binding, method, params, code) in [
        (&chat.binding, "session.send", &send, "session_moving"),
        (
            &chat.binding,
            "harness.host_start",
            &spec,
            "view_not_installed",
        ),
        (
            &chat.binding,
            "session.adopt",
            &adoption,
            "view_not_installed",
        ),
        (&other, "harness.host_start", &spec, "not_owner"),
        (&other, "session.adopt", &adoption, "not_owner"),
    ] {
        assert_eq!(
            chat.f
                .call(binding, method, params.clone())
                .await
                .unwrap_err()
                .code,
            code,
            "{method}"
        );
    }

    let cut = view(vec![Edit::new(
        1,
        EditOp::Cut {
            through: "reply".into(),
        },
    )]);
    chat.stage("view", cut.clone(), 42).await.unwrap();
    assert_eq!(
        chat.f
            .call(&chat.binding, "session.send", send.clone())
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    let mut no_folder = chat.binding.clone();
    no_folder.stamp.as_mut().unwrap().workdir = None;
    assert_eq!(
        chat.f
            .call(&no_folder, "harness.host_start", spec.clone())
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    assert_eq!(
        chat.f
            .call(
                &chat.binding,
                "harness.host_start",
                start("claude-sonnet-5", false)
            )
            .await
            .unwrap_err()
            .code,
        "compaction_unavailable"
    );
    let mut wrong_provider = spec.clone();
    wrong_provider["plan"]["compaction_item"]["provider"] = json!("aft");
    assert_eq!(
        chat.f
            .call(&chat.binding, "harness.host_start", wrong_provider)
            .await
            .unwrap_err()
            .code,
        "compaction_unavailable"
    );
    assert!(chat.f.host.launches.lock().unwrap().is_empty());

    let journal = chat
        .f
        .runner
        .move_hosts
        .import_pi_path(chat.f._dir.path(), &chat.reference)
        .unwrap();
    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
    std::fs::write(&journal, b"installed journal").unwrap();
    chat.f
        .call(&chat.binding, "harness.host_start", spec)
        .await
        .unwrap();
    {
        let launches = chat.f.host.launches.lock().unwrap();
        assert_eq!(launches[0].native_id.as_ref().unwrap().0, native_for(PI));
        assert_eq!(
            launches[0]
                .private_host_paths
                .as_ref()
                .unwrap()
                .session_dir
                .join("session.jsonl"),
            journal
        );
    }
    let compaction = chat.f.runner.compaction().unwrap();
    let stored = compaction.sessions.store.load(&chat.reference).unwrap();
    assert_eq!(stored.views.base.as_ref().unwrap().checkpoint, 42);
    assert_eq!(stored.views.base.as_ref().unwrap().ordinal, 3);
    assert_eq!(serde_json::to_value(&stored.views.applied).unwrap(), cut);
    assert!(stored.views.waiting_moved_view.is_none());
    assert_eq!(
        chat.f
            .call(&chat.binding, "session.send", send)
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    assert_eq!(
        chat.f
            .runner
            .compaction_step(&chat.reference, "test", None, None, None)
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    chat.f
        .runner
        .compaction_notify(&chat.reference)
        .await
        .unwrap();
    for method in ["compaction.setup", "compaction.ride", "compaction.notice"] {
        assert!(mc.calls_to(method).is_empty());
    }
    assert_eq!(
        chat.f
            .call(&other, "session.adopt", adoption.clone())
            .await
            .unwrap_err()
            .code,
        "not_owner"
    );
    chat.f
        .host
        .forbid_history_reads
        .store(false, Ordering::SeqCst);
    chat.f
        .call(&chat.binding, "session.adopt", adoption)
        .await
        .unwrap();
}
