use super::*;
use crate::runner::stand_in;
use serde_json::json;
use serde_json::Value;

impl Rig {
    fn restart_json(&self) -> Value {
        serde_json::to_value(self.stored().restart).unwrap()
    }

    fn seed_old_restart_markers(&self) {
        self.rewrite(|run| {
            let mut restart = serde_json::to_value(&run.restart).unwrap();
            restart["since_ms"] = json!(1);
            restart["cuts"] = json!(3);
            restart["trigger"] = json!("old-trigger");
            restart["awaiting_step"] = json!(true);
            run.restart = serde_json::from_value(restart).unwrap();
        });
    }
}

macro_rules! while_paused {
    ($name:ident, $rig:ident, $body:block) => {
        #[tokio::test]
        async fn $name() {
            let $rig = Rig::start(stand_in::owner(), false, true).await;
            $rig.f.runner.set_resume_after_restart(true);
            $rig.pause().await;
            $body
        }
    };
}

while_paused!(budget_check_spend_pause_is_not_waiting_for_restart, rig, {
    assert!(!rig.stored().is_waiting_for_restart());
});

while_paused!(
    budget_check_spend_pause_does_not_make_session_wait_for_restart,
    rig,
    {
        assert!(!rig.f.runner.waits_for_restart(&rig.session).unwrap());
    }
);

while_paused!(
    budget_check_spend_pause_has_no_pending_restart_trigger,
    rig,
    {
        rig.seed_old_restart_markers();
        assert!(!rig
            .f
            .runner
            .restart_trigger_pending(&rig.session, "old-trigger")
            .unwrap());
        rig.f
            .runner
            .confirm_restart_step(&rig.session, &["old-trigger"])
            .await
            .unwrap();
        assert_eq!(rig.restart_json()["since_ms"], 1);
    }
);

while_paused!(
    budget_check_spend_pause_does_not_force_a_full_restart_step,
    rig,
    {
        rig.seed_old_restart_markers();
        assert!(!rig.f.runner.restart_needs_full_step(&rig.session).unwrap());
    }
);

while_paused!(budget_check_spend_pause_does_not_try_restart_turn, rig, {
    let before = rig.restart_json();
    let mut guard = Some(rig.f.runner.lock(&rig.session).await);
    assert!(
        rig.f
            .runner
            .try_restart_turn(&rig.session, &mut guard)
            .await
            .unwrap(),
        "the spend pause must fence idle observation and queue offers"
    );
    assert!(guard.is_some());
    assert_eq!(rig.f.host.restart_offers.load(SeqCst), 0);
    assert_eq!(rig.restart_json(), before);
});

while_paused!(
    budget_check_spend_pause_is_not_settled_as_a_restart_wait,
    rig,
    {
        let before = rig.restart_json();
        rig.f.clock.store(9_000_000, SeqCst);
        assert!(!rig
            .f
            .runner
            .settle_restart_wait(&rig.session, Some("host_unavailable"))
            .unwrap());
        assert_eq!(rig.restart_json(), before);
        assert!(rig.stored().is_spend_paused());
    }
);

while_paused!(
    budget_check_spend_pause_is_not_sealed_as_a_restart_cut,
    rig,
    {
        let before = rig.restart_json();
        rig.f
            .runner
            .seal_session_restart(&rig.session, "host_exited")
            .await
            .unwrap();
        assert_eq!(rig.restart_json(), before);
        assert!(rig.stored().is_spend_paused());
    }
);

while_paused!(
    budget_check_spend_pause_cuts_do_not_count_toward_restart_loop,
    rig,
    {
        rig.seed_old_restart_markers();
        assert!(!rig.stored().restart.unwrap().too_many_cuts());
    }
);

while_paused!(budget_check_spend_pause_does_not_expire, rig, {
    assert!(!rig.stored().restart.unwrap().expired(9_000_000, false));
});

while_paused!(
    budget_check_spend_pause_is_not_cancelled_as_a_restart_wait,
    rig,
    {
        let mut run = rig.stored();
        let before = rig.restart_json();
        assert!(!rig
            .f
            .runner
            .cancel_restart_wait(&rig.session, &mut run)
            .unwrap());
        assert_eq!(rig.restart_json(), before);
        assert!(rig.stored().is_spend_paused());
        assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
        let reply = rig
            .f
            .call(&rig.owner, "run.cancel", json!({"run_id":rig.run}))
            .await
            .unwrap();
        assert_eq!(reply, "ack");
        assert_eq!(rig.stored().state, "cancelled");
        assert_eq!(
            rig.f
                .runner
                .store
                .next_budget_release()
                .unwrap()
                .unwrap()
                .hold_id,
            "hold-a"
        );
    }
);

while_paused!(
    budget_check_host_exit_and_relaunch_failure_leave_the_pause_unchanged,
    rig,
    {
        let runner = &rig.f.runner;
        let before = rig.restart_json();
        let stored = runner.session(&rig.session).unwrap().unwrap();
        let generation = stored.host.as_ref().unwrap().host.id.0.clone();
        runner
            .park_exited_generation(
                &rig.session,
                &stored.key,
                &generation,
                "host_exited",
                &Default::default(),
            )
            .await
            .unwrap();
        let mut parked = runner.session(&rig.session).unwrap().unwrap();
        assert!(parked.host.is_none());
        assert_eq!(rig.restart_json(), before);
        runner
            .relaunch_failed(
                &rig.session,
                &mut parked,
                "host_unavailable",
                Some("host_exited"),
            )
            .unwrap();
        assert_eq!(rig.restart_json(), before);
        assert!(rig.stored().is_spend_paused());
        assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
    }
);

#[tokio::test(start_paused = true)]
async fn budget_check_watcher_and_restart_leave_pause_and_pending_send_untouched() {
    let mut rig = Rig::start(stand_in::owner(), false, true).await;
    rig.pause().await;
    let mut before = rig.restart_json();
    let initial_schedule = before.as_object_mut().unwrap().remove("reask").unwrap();
    rig.f.clock.store(9_000_000, SeqCst);
    let queued = rig
        .f
        .call(
            &rig.owner,
            "session.send",
            json!({"prompt":"second", "send_id":"queued"}),
        )
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    rig.f.host.stop_turn(&rig.f.host.only());
    rig.f.handover_finished(&rig.session).await;
    rig.f.observe(&rig.session).await;
    rig.f.runner.sweep().await;
    rig.restart(true);
    rig.f.runner.sweep().await;
    let queued = rig
        .f
        .call(
            &rig.owner,
            "session.send_status",
            json!({"send_id":"queued"}),
        )
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    let mut after = rig.restart_json();
    let current_schedule = after.as_object_mut().unwrap().remove("reask").unwrap();
    assert_eq!(after, before);
    assert_eq!(current_schedule["id"], initial_schedule["id"]);
    assert!(
        current_schedule["tick_ms"].as_u64().unwrap()
            > initial_schedule["tick_ms"].as_u64().unwrap()
    );
    assert_eq!(rig.f.host.restart_offers.load(SeqCst), 0);
    assert!(rig.stored().is_spend_paused());
    assert_eq!(
        rig.main("two").await["refused"]["routing_code"],
        "spend_limit"
    );
}
