use super::*;
use serde_json::{json, Value};
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    Principal,
};

async fn request(principal: Principal, session: &str, scope: Value, serving: Serving) -> Frame {
    let expect_prompt = matches!(serving, Serving::Ready { .. });
    let (_startup, watched) = tokio::sync::watch::channel(serving);
    let (mut client, mut server) = tokio::io::duplex(8192);
    let (tx, mut rx) = mpsc::channel(8);
    let task = tokio::spawn(async move {
        serve_from(
            &mut server,
            &tx,
            Arc::new(Health::default()),
            watched,
            &crate::drain::Drain::default(),
            None,
            None,
        )
        .await
    });
    let binding = json!({"op":"route.bind","route_channel":7,"epoch":1,
        "principal":principal,"identity":{"harness":"ck","session":session},"scope":scope,
        "target":{"kind":"management_surface","module_id":MODULE_ID}});
    let bind = Frame::build(
        FrameType::Request,
        flags(),
        0,
        0,
        1,
        binding.to_string().into_bytes(),
    )
    .unwrap();
    write_frame(&mut client, &bind).await.unwrap();
    assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);

    let body = json!({"method":retention_apply::OPERATION,"params":{
        "owner":{"kind":"reserved","module_id":"example"},"sessions":[],
        "policy":{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}
    }});
    let call = Frame::build(
        FrameType::Request,
        flags(),
        7,
        1,
        2,
        body.to_string().into_bytes(),
    )
    .unwrap();
    write_frame(&mut client, &call).await.unwrap();
    if expect_prompt {
        use subc_protocol::session::{OperatorConfirmReply, OperatorConfirmRequest};
        let prompt = rx.recv().await.unwrap();
        assert_eq!(prompt.header.ty, FrameType::Request);
        let body: OperatorConfirmRequest = serde_json::from_slice(&prompt.body).unwrap();
        assert_eq!(body.operation.as_deref(), Some(retention_apply::OPERATION));
        let approval = Frame::build(
            FrameType::Response,
            flags(),
            0,
            0,
            prompt.header.corr,
            serde_json::to_vec(&OperatorConfirmReply::confirmed()).unwrap(),
        )
        .unwrap();
        write_frame(&mut client, &approval).await.unwrap();
    }
    let reply = rx.recv().await.unwrap();
    drop(client);
    task.await.unwrap().unwrap();
    reply
}

#[tokio::test]
async fn retention_apply_refuses_owner_module_even_on_unscoped_management_route() {
    let owner = Principal::Reserved {
        module_id: "example".into(),
    };
    let reply = request(owner, "", Value::Null, Serving::Unavailable).await;
    assert_eq!(reply.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
        "caller_forbidden"
    );
}

#[tokio::test]
async fn retention_apply_refuses_session_bound_direct_caller() {
    let scope = ScopeStamp::new(Principal::Direct, "worker", 1, ScopeKind::Worker);
    for (session, scope) in [("", json!(scope)), ("worker-chat", Value::Null)] {
        let reply = request(Principal::Direct, session, scope, Serving::Unavailable).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        assert_eq!(
            serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
            "caller_forbidden"
        );
    }
}

#[tokio::test]
async fn retention_apply_routes_the_operators_request_to_the_runner() {
    let rig = crate::runner::stand_in::fixture();
    let serving = Serving::Ready {
        runner: rig.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    };
    let reply = request(Principal::Direct, "", Value::Null, serving).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap(),
        json!({"result":{"sessions":[]}})
    );
    let manifest = manifest(None);
    assert!(manifest.provides.iter().any(|role| matches!(role, ProviderRole::ManagementSurface { operations, .. }
        if operations.iter().any(|op| op.name == retention_apply::OPERATION && matches!(op.kind, ManagementOperationKind::Mutate)))));
}
