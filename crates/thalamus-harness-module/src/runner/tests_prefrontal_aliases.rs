use super::*;
use crate::runner::{
    delivery,
    stand_in::{binding_as, fixture},
};
use cortexkit_role_llm_runner::delivery_order::{self as order, PlanSender};
use cortexkit_role_llm_runner::send::Delivery;

fn reserved(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

#[tokio::test]
async fn prefrontal_stored_owners_admit_both_names_without_rewriting() {
    for (stored, caller) in [
        ("prefrontal-core", "prefrontal"),
        ("prefrontal", "prefrontal-core"),
    ] {
        let f = fixture();
        let mut creator = binding_as(stored);
        creator.stamp.as_mut().unwrap().owner = reserved(stored);
        f.call(&creator, "session.send", send("hello", "first"))
            .await
            .unwrap();
        let reference = creator.session_ref().unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        assert_eq!(session.owner.principal, reserved(stored));
        let alias = binding_as(caller);
        assert!(session.owner.admits(&alias));
        f.runner.admit_session(&alias, "session.refresh").unwrap();
        for principal in [reserved("other"), Principal::Direct, Principal::Unverified] {
            let mut other = alias.clone();
            other.principal = Some(principal);
            assert!(!session.owner.admits(&other));
        }
        for flow in [true, false] {
            let mut carried = alias.clone();
            let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
            if flow {
                attributes.flow_id = Some("flow".into());
            } else {
                attributes.run_id = Some("run".into());
            }
            assert!(!session.owner.admits(&carried));
        }
        let scoped = Owner {
            principal: reserved("creator"),
            scope_owner: Some(reserved(stored)),
        };
        assert!(scoped.admits(&alias));
        let mut observed = session.clone();
        let mut stamp = alias.stamp.clone().unwrap();
        stamp.owner = reserved(caller);
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        observed.observe_head_scope(Some(&stamp));
        assert!(observed.head_scope);
        stamp.owner = reserved("other");
        stamp.kind = subc_protocol::scope::ScopeKind::Worker;
        observed.observe_head_scope(Some(&stamp));
        assert!(observed.head_scope);
        assert_eq!(
            f.runner.session(&reference).unwrap().unwrap().owner,
            session.owner
        );
    }
}

#[tokio::test]
async fn prefrontal_agent_streams_accept_both_reserved_owners_only() {
    let f = fixture();
    let creator = binding_as("prefrontal-core");
    f.call(&creator, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let mut session = f
        .runner
        .session(&creator.session_ref().unwrap())
        .unwrap()
        .unwrap();
    session.launch.agent = Some("agent-a".into());
    for module in ["prefrontal-core", "prefrontal"] {
        session.owner.principal = reserved(module);
        assert!(crate::agent_streams::is_agent_head(&session));
    }
    for principal in [reserved("other"), Principal::Direct, Principal::Unverified] {
        session.owner.principal = principal;
        assert!(!crate::agent_streams::is_agent_head(&session));
    }
    session.owner.principal = reserved("prefrontal");
    session.launch.agent = None;
    assert!(!crate::agent_streams::is_agent_head(&session));
    session.launch.agent = Some(String::new());
    assert!(!crate::agent_streams::is_agent_head(&session));
    session.launch.agent = Some("agent-a".into());
    session.expired_at = Some(1);
    assert!(!crate::agent_streams::is_agent_head(&session));
}

#[test]
fn prefrontal_sender_grants_prefer_exact_spelling_over_aliases() {
    for (caller, alias) in [
        ("prefrontal", "prefrontal-core"),
        ("prefrontal-core", "prefrontal"),
    ] {
        let denied = PlanSender::new(caller);
        let allowed = PlanSender::new(alias).with_interrupt();
        let both = vec![allowed.clone(), denied.clone()];
        assert_eq!(delivery::sender_for_plan(&both, caller), caller);
        assert!(!delivery::sender_grant(&both, caller).unwrap().interrupt);
        let admit = |senders: &[PlanSender]| {
            order::admit_delivery(
                delivery::sender_for_plan(senders, caller),
                Some(""),
                senders,
                Delivery::Interrupt,
            )
        };
        assert_eq!(admit(&both), admit(&[denied]));
        assert!(admit(&both).is_err());
        assert!(admit(&[allowed]).is_ok());
        assert!(delivery::sender_grant(&both, "other").is_none());
    }
}

#[tokio::test]
async fn prefrontal_plan_readers_senders_and_fork_callers_accept_aliases() {
    for (listed, caller) in [
        ("prefrontal-core", "prefrontal"),
        ("prefrontal", "prefrontal-core"),
    ] {
        let f = fixture();
        let mut creator = binding_as("session-owner");
        creator.stamp.as_mut().unwrap().owner = reserved("session-owner");
        let mut params = send("hello", "first");
        params["plan"] = worker_plan();
        params["plan"]["readers"] = json!([listed]);
        params["plan"]["senders"] = json!([PlanSender::new(listed).with_interrupt()]);
        params["plan"]["fork_callers"] = json!([listed]);
        f.call(&creator, "session.send", params).await.unwrap();
        let alias = binding_as(caller);
        for method in [
            "session.read",
            "session.send",
            "run.cancel",
            "session.stop_all",
            "session.upload_begin",
            "session.head",
        ] {
            f.runner.admit_session(&alias, method).unwrap();
        }
        assert!(f
            .runner
            .admit_session(&binding_as("other"), "session.read")
            .is_err());
        let refusal = f
            .call(&alias, "session.fork_prepare", json!({}))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::FORK_UNSUPPORTED);
        let session = f
            .runner
            .session(&creator.session_ref().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(session.readers, Some(vec![listed.into()]));
        assert_eq!(session.senders[0].module, listed);
    }
}

#[test]
fn prefrontal_plan_yields_accepts_either_scope_owner_without_rewriting() {
    for owner in ["prefrontal", "prefrontal-core"] {
        for listed in ["prefrontal", "prefrontal-core"] {
            let plan = json!({"senders": [{"module": listed, "yields": true}]});
            delivery::check_yields_owner(
                plan.as_object().unwrap(),
                GROUPS_OPENCODE2,
                Some(&reserved(owner)),
            )
            .unwrap();
            assert_eq!(plan["senders"][0]["module"], listed);
            assert!(delivery::check_yields_owner(
                plan.as_object().unwrap(),
                GROUPS_OPENCODE2,
                Some(&reserved("other"))
            )
            .is_err());
        }
    }
}

/// A send caught across the rename was recorded under the old spelling; the new one
/// reads its status and replays it as the same send, never a second one.
#[tokio::test]
async fn prefrontal_send_records_are_found_under_either_spelling() {
    for (stored, caller) in [
        ("prefrontal-core", "prefrontal"),
        ("prefrontal", "prefrontal-core"),
    ] {
        let f = fixture();
        let mut creator = binding_as(stored);
        creator.stamp.as_mut().unwrap().owner = reserved(stored);
        let first = send("hello", "caught-across-the-rename");
        let sent = f
            .call(&creator, "session.send", first.clone())
            .await
            .unwrap();
        let alias = binding_as(caller);
        let status = f
            .call(
                &alias,
                "session.send_status",
                json!({"send_id": "caught-across-the-rename"}),
            )
            .await
            .unwrap();
        assert_eq!(status["run_id"], sent["run_id"], "{status}");
        let replay = f.call(&alias, "session.send", first.clone()).await.unwrap();
        assert_eq!(replay["run_id"], sent["run_id"], "{replay}");
        let reference = creator.session_ref().unwrap();
        let keys: Vec<String> = f
            .runner
            .store
            .snapshot(&reference, |tx| tx.sends::<SendRecord>())
            .unwrap()
            .into_iter()
            .map(|record| record.send_id)
            .filter(|key| key.contains("caught-across-the-rename"))
            .collect();
        assert_eq!(
            keys,
            vec![json!([stored, "caught-across-the-rename"]).to_string()],
            "the replay wrote a second record"
        );
        assert!(f
            .call(
                &binding_as("other"),
                "session.send_status",
                json!({"send_id": "caught-across-the-rename"}),
            )
            .await
            .is_err());
    }
}
