//! Plan-named readers on an Antigravity session (llm-runner `app_readers`). The shared
//! runner admits them as on every other host: the plan's `readers` list is checked and
//! frozen with the session, each listed module may do every read Antigravity serves, and
//! any other module is refused `scope_owner_mismatch` and may not send.
use super::*;
use crate::runner::stand_in::{binding_as, fixture_for};

/// `module`'s binding on the Antigravity session `s1`, under the scope prefrontal-core owns.
fn on_antigravity(module: &str) -> Binding {
    let mut binding = binding_as(module);
    binding.identity = BindIdentity::new(host::ANTIGRAVITY, "s1");
    binding
}

/// The reads a plan-named reader makes on an Antigravity session: each read op
/// Antigravity serves, with history in both its raw and its display form.
fn reads(run_id: &Value) -> [(&'static str, Value); 6] {
    [
        ("session.head", json!({})),
        ("session.read", json!({})),
        ("session.read", json!({"include_display_facts": true})),
        ("session.history", json!({})),
        ("session.history", json!({"form": "display"})),
        ("run.status", json!({"run_id": run_id})),
    ]
}

#[tokio::test]
async fn an_antigravity_plan_admits_its_named_readers_and_no_one_else() {
    let f = fixture_for(host::ANTIGRAVITY);
    let owner = on_antigravity("prefrontal-core");
    let mut request = send("hello", "first");
    request["plan"] = worker_plan();
    request["plan"]["readers"] = json!(["occipital"]);
    let accepted = f
        .call(&owner, "session.send", request)
        .await
        .expect("the plan naming readers was refused");
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "general kenobi");
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.harness, host::ANTIGRAVITY);
    assert_eq!(session.readers, Some(vec!["occipital".to_owned()]));

    // The named reader is admitted to every read Antigravity serves. The stand-in host
    // stores OpenCode-shaped rows that an Antigravity session can't project, so this
    // checks admission alone; the real-agent test in the module reads the pages.
    let reader = on_antigravity("occipital");
    // The plan is already frozen even when the moved history is still loading.
    assert!(f.runner.answers_during_intake(&reader, "session.plan_view"));
    for (method, params) in reads(&accepted["run_id"]) {
        f.runner
            .admit_session(&reader, method)
            .unwrap_or_else(|refusal| panic!("the reader's {method} {params}: {refusal:?}"));
    }
    f.runner
        .admit_session(&reader, "session.subscribe")
        .expect("a reader the plan names may subscribe");

    // A reader is not a sender.
    let refused = f
        .call(&reader, "session.send", send("from the reader", "reader"))
        .await
        .expect_err("a reader sent");
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH, "{refused:?}");

    // A module the plan doesn't name reads nothing, and the refusal names nobody.
    let stranger = on_antigravity("stranger");
    for (method, params) in reads(&accepted["run_id"]) {
        let refused = f
            .call(&stranger, method, params.clone())
            .await
            .expect_err("a module the plan doesn't name read the session");
        assert_eq!(
            refused.code,
            errors::SCOPE_OWNER_MISMATCH,
            "{method} {params}"
        );
        assert_eq!(refused.detail, None, "{method} {params}");
    }
    let Err(refused) = f
        .runner
        .subscribe(&stranger, &json!({"from": "start"}))
        .await
    else {
        panic!("a module the plan doesn't name subscribed");
    };
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH);

    // The Antigravity describe tells readers so.
    let described = f
        .call(&owner, "role.describe", json!({}))
        .await
        .expect("the Antigravity describe");
    let described = cortexkit_role_llm_runner::describe::check_describe(&described)
        .expect("the Antigravity describe fails the consumer check");
    assert!(described.declares(groups::APP_READERS));
}
