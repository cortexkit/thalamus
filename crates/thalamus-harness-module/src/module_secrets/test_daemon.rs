//! The SDK side of a unit test's fake daemon. Real-daemon tests use the supervised
//! Claustrum stand-in instead, so attestation is checked by the real daemon there.

use super::test_wire_fixture;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{authenticate_server, read_frame, write_frame};

pub(crate) type State = Arc<Mutex<test_wire_fixture::Vault>>;
pub(crate) type Extension = Arc<dyn Fn(&Frame, &Value) -> Option<Value> + Send + Sync>;

pub(crate) async fn serve(
    peer: tokio::net::TcpStream,
    key: Vec<u8>,
    daemon_id: [u8; 16],
    version: String,
    state: State,
) {
    serve_with(peer, key, daemon_id, version, state, None).await;
}

pub(crate) async fn serve_with(
    mut peer: tokio::net::TcpStream,
    key: Vec<u8>,
    daemon_id: [u8; 16],
    version: String,
    state: State,
    extension: Option<Extension>,
) {
    authenticate_server(
        &mut peer,
        &key,
        &daemon_id,
        &version,
        std::time::Duration::from_secs(60),
    )
    .await
    .expect("the SDK peer authenticates to its fake daemon");
    while let Ok(Some(request)) = read_frame(&mut peer).await {
        if request.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let response = if let Some(response) = extension
            .as_ref()
            .and_then(|extension| extension(&request, &body))
        {
            response
        } else if request.header.channel == 0 {
            match body["op"].as_str().unwrap_or_default() {
                "server.describe" => {
                    json!({"op":"server.describe","protocol_ver":2,"subc_ops":["route.open","catalog.watch","catalog.list"],"capabilities":["scope-personal/v1"],"connected_clients":1})
                }
                "catalog.watch" => json!({"op":"catalog.watch","generation":1}),
                "catalog.list" => {
                    json!({"op":"catalog.list","generation":1,"subc_ops":[],"modules":[]})
                }
                "route.open" if body["target"]["module_id"] == "claustrum" => {
                    assert!(state.lock().unwrap().control(0, 0, &json!({"op":"route.bind","route_channel":7,"epoch":1,
                        "target":{"kind":"management_surface","module_id":"claustrum"},
                        "identity":subc_protocol::BindIdentity::new("callosum-self", "credential-resolver"),
                        "principal":{"kind":"reserved","module_id":"thalamus-harness"},
                        "caller":subc_protocol::peer::CallerAttestation::new("fixture",1,1,
                            subc_protocol::peer::CallerClaim::Own,false,
                            subc_protocol::peer::CallerOrigin::Development,"fixture").unwrap()})).is_some());
                    json!({"op":"route.open","route_channel":7,"route_epoch":1})
                }
                // Agent Foundational Toolkit, which has no command running for any chat.
                "route.open" if body["target"]["module_id"] == "aft" => {
                    json!({"op":"route.open","route_channel":8,"route_epoch":1})
                }
                "route.open" => break,
                "route.close" => json!({"op":"route.close"}),
                _ => panic!("unexpected SDK control operation {}", body["op"]),
            }
        } else if body["method"] == "scope.background_tasks" {
            json!({"result": {"running": [], "complete": true}})
        } else {
            state
                .lock()
                .unwrap()
                .answer(request.header.channel, request.header.epoch, &body)
        };
        let frame_type = if body["op"] == "catalog.watch" {
            FrameType::StreamData
        } else {
            FrameType::Response
        };
        let response = Frame::build(
            frame_type,
            Flags(0),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&response).unwrap(),
        )
        .unwrap();
        if write_frame(&mut peer, &response).await.is_err() {
            return;
        }
    }
}
