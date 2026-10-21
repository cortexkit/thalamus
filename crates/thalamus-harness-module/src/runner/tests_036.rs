use super::*;
use cortexkit_role_llm_runner::delivery_order::{self, Boundary, Mode};
use cortexkit_role_llm_runner::describe::RoleDescribe;

#[test]
fn undeclared_lists_preserve_the_original_delivery_and_skip_undeclared_members() {
    let describe = RoleDescribe::default().with_capabilities(vec![groups::DELIVERY_ORDER.into()]);
    let modes = [Mode::Steer, Mode::IdleStart];
    let refusal = super::super::delivery::check_declared(&modes, &describe).unwrap_err();
    assert_eq!(refusal.code, "delivery_unsupported");
    assert_eq!(
        refusal.detail,
        Some(json!({"delivery":["steer","idle_start"]}))
    );
    for (declared, expected) in [
        (
            vec![groups::DELIVERY_ORDER],
            vec![Mode::ToolResult, Mode::TurnSystem],
        ),
        (vec![groups::STEER], vec![Mode::Steer]),
        (vec![groups::QUEUE], vec![Mode::IdleStart]),
    ] {
        let all = [
            Mode::ToolResult,
            Mode::TurnSystem,
            Mode::Steer,
            Mode::IdleStart,
        ];
        assert_eq!(
            super::super::delivery::declared_modes(
                &all,
                &RoleDescribe::default()
                    .with_capabilities(declared.into_iter().map(str::to_owned).collect())
            ),
            expected
        );
    }
    let mixed = [Mode::Steer, Mode::IdleStart];
    let describe = RoleDescribe::default().with_capabilities(vec![groups::QUEUE.into()]);
    super::super::delivery::check_declared(&mixed, &describe).unwrap();
    let declared = super::super::delivery::declared_modes(&mixed, &describe);
    assert_eq!(
        delivery_order::choose(&declared, &Boundary::default().with_run_in_progress()),
        None
    );
    assert_eq!(
        delivery_order::choose(&declared, &Boundary::default().with_idle()),
        Some(Mode::IdleStart)
    );
    let narrowed = super::super::describe_contract(host::RunLimitSupport::default());
    assert_eq!(
        super::super::delivery::declared_modes(
            &[
                Mode::TurnSystem,
                Mode::ToolResult,
                Mode::Steer,
                Mode::IdleStart
            ],
            &narrowed
        ),
        [Mode::ToolResult, Mode::Steer, Mode::IdleStart]
    );
}

#[tokio::test]
async fn turn_system_only_is_refused_without_writes_and_mixed_lists_fall_through() {
    let f = fixture();
    let mut unsupported = send("system only", "unsupported");
    unsupported["delivery"] = json!(["turn_system"]);
    let refusal = f
        .call(&owner(), "session.send", unsupported)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "delivery_unsupported");
    assert_eq!(refusal.detail, Some(json!({"delivery":["turn_system"]})));
    assert_eq!(f.sessions_written(), 0);
    assert!(f.host.launches.lock().unwrap().is_empty());

    let mut mixed = send("mixed", "mixed");
    mixed["delivery"] = json!(["turn_system", "tool_result", "steer", "idle_start"]);
    let reply = f.call(&owner(), "session.send", mixed).await.unwrap();
    assert_eq!(reply["state"], "active");
    assert_eq!(reply["delivered"]["as"], "turn");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"][0]["delivered_as"]["mode"], "idle_start");
    assert_eq!(page["messages"][0]["role"], "user");
    assert!(!page.to_string().contains("system only"));
}
