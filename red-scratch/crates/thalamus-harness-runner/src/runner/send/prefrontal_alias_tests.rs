use super::*;

#[test]
fn prefrontal_message_marks_keep_and_relay_accept_alias_scope_owners() {
    for (caller, owner) in [
        ("prefrontal", "prefrontal-core"),
        ("prefrontal-core", "prefrontal"),
    ] {
        let mut binding = super::super::stand_in::binding_as(caller);
        binding.stamp.as_mut().unwrap().owner = Principal::Reserved {
            module_id: owner.into(),
        };
        for params in [
            json!({"notice": true, "keep": true}),
            json!({"speaks_for": {"agent_id": "agent-a"}}),
        ] {
            message_marks(
                &binding,
                super::super::GROUPS_OPENCODE2,
                params.as_object().unwrap(),
            )
            .unwrap();
            let mut other = binding.clone();
            other.principal = Some(Principal::Reserved {
                module_id: "other".into(),
            });
            assert!(message_marks(
                &other,
                super::super::GROUPS_OPENCODE2,
                params.as_object().unwrap()
            )
            .is_err());
        }
    }
}

#[test]
fn prefrontal_newer_scope_accepts_alias_owner_but_not_another_scope() {
    for (recorded, caller) in [
        ("prefrontal-core", "prefrontal"),
        ("prefrontal", "prefrontal-core"),
    ] {
        let mut binding = super::super::stand_in::binding_as(caller);
        let stamp = binding.stamp.as_mut().unwrap();
        stamp.owner = Principal::Reserved {
            module_id: caller.into(),
        };
        stamp.scope_epoch = 2;
        let scope = crate::management::SessionScope {
            owner: Principal::Reserved {
                module_id: recorded.into(),
            },
            scope_ref: stamp.scope_ref.clone(),
            epoch: 1,
            project_id: None,
        };
        assert_eq!(newer_scope(Some(&scope), Some(stamp)).unwrap().epoch, 2);
        // The same epoch under the other spelling is the rename: the scope follows the
        // owner's new name; under the recorded spelling it is unchanged.
        stamp.scope_epoch = 1;
        let renamed = newer_scope(Some(&scope), Some(stamp)).unwrap();
        assert_eq!((renamed.epoch, renamed.owner), (1, stamp.owner.clone()));
        stamp.owner = scope.owner.clone();
        assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
        stamp.scope_epoch = 0;
        stamp.owner = Principal::Reserved {
            module_id: caller.into(),
        };
        assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
        stamp.scope_epoch = 2;
        stamp.owner = Principal::Reserved {
            module_id: "other".into(),
        };
        assert!(newer_scope(Some(&scope), Some(stamp)).is_none());
    }
}
