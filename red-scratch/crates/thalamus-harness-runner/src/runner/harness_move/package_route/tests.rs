use super::*;
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, read_frame, write_frame, ConnectionInfo,
    Endpoint, SCHEMA_VERSION,
};
use tokio::net::{TcpListener, TcpStream};

async fn reply(peer: &mut TcpStream, request: &Frame, ty: FrameType, body: &Value) {
    let header = &request.header;
    let bytes = serde_json::to_vec(body).unwrap();
    let frame = Frame::build(
        ty,
        Flags(0),
        header.channel,
        header.epoch,
        header.corr,
        bytes,
    );
    write_frame(peer, &frame.unwrap()).await.unwrap();
}

/// A daemon on the loopback that opens one route, or refuses it, and answers its requests with
/// `answers`, in order. Gives back what it was asked.
async fn daemon(
    listener: TcpListener,
    info: ConnectionInfo,
    module_is_there: bool,
    answers: Vec<(FrameType, Value)>,
) -> Vec<Value> {
    let (mut peer, _) = listener.accept().await.unwrap();
    let wait = Duration::from_secs(2);
    authenticate_server(
        &mut peer,
        &info.key,
        &info.daemon_id,
        &info.daemon_ver,
        wait,
    )
    .await
    .unwrap();
    let mut answers = answers.into_iter();
    let mut asked = Vec::new();
    while let Ok(Some(request)) = read_frame(&mut peer).await {
        if request.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let (ty, answer) = match body["op"].as_str() {
            Some("server.describe") => (
                FrameType::Response,
                json!({"op":"server.describe","protocol_ver":2,"subc_ops":["route.open"],
                    "capabilities":[],"connected_clients":1}),
            ),
            Some("route.open") => {
                asked.push(body);
                if module_is_there {
                    let opened = json!({"op":"route.open","route_channel":7,"route_epoch":1});
                    (FrameType::Response, opened)
                } else {
                    let refused = json!({"code":"module_unavailable","message":"not running"});
                    (FrameType::Error, refused)
                }
            }
            _ => {
                asked.push(body);
                answers.next().unwrap()
            }
        };
        reply(&mut peer, &request, ty, &answer).await;
    }
    asked
}

/// Ask the module `broca` for pages over the real client until `answers` are used up.
async fn ask(
    module_is_there: bool,
    answers: Vec<(FrameType, Value)>,
) -> (Vec<Result<Value, PageError>>, Vec<Value>) {
    let folder = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let file = folder.path().join("connection.json");
    subc_transport::connection_file::write_atomic(&file, &info).unwrap();
    let calls = answers.len().max(1);
    let daemon = tokio::spawn(daemon(listener, info, module_is_there, answers));
    let source = Daemon::new(file, Default::default());
    let route = source.open("broca", "chat-two").await.unwrap();
    let mut got = Vec::new();
    for _ in 0..calls {
        let params = json!({"package_id": "pkg", "offset": 0, "limit": 10});
        let wait = Duration::from_secs(5);
        got.push(route.call("harness_move.package_page", params, wait).await);
    }
    drop(route);
    let asked = tokio::time::timeout(Duration::from_secs(10), daemon);
    (got, asked.await.unwrap().unwrap())
}

#[tokio::test]
async fn pages_are_asked_for_on_the_other_modules_own_route() {
    let page = json!({"package_id": "pkg", "offset": 0});
    let gone = json!({"code": "harness_move_package_gone", "message": "released"});
    let (got, asked) = ask(
        true,
        vec![
            (FrameType::Response, json!({"result": page})),
            (FrameType::Response, json!({"error": gone})),
            (FrameType::Error, gone),
            (FrameType::Response, json!({"neither": 1})),
        ],
    )
    .await;
    assert_eq!(asked[0]["target"]["module_id"], "broca", "{}", asked[0]);
    assert_eq!(asked[0]["identity"]["session"], "chat-two", "{}", asked[0]);
    assert_eq!(
        asked[1],
        json!({"method": "harness_move.package_page",
            "params": {"package_id": "pkg", "offset": 0, "limit": 10}})
    );
    assert_eq!(*got[0].as_ref().unwrap(), page);
    for refused in &got[1..3] {
        let Err(PageError::Refused { code, .. }) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(code, "harness_move_package_gone");
    }
    assert!(matches!(got[3], Err(PageError::Away(_))), "{:?}", got[3]);
}

#[tokio::test]
async fn a_module_that_is_not_there_can_be_asked_again() {
    let (got, _) = ask(false, Vec::new()).await;
    assert!(matches!(got[0], Err(PageError::Away(_))), "{:?}", got[0]);
}
