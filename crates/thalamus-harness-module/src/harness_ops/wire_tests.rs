use super::*;
use crate::{
    harness_discovery::{DiscoverableHarness, SelectionMode},
    harness_ops::tests::{receive_download, Rig},
};
use subc_protocol::{
    session::{OperatorConfirmKind, OperatorConfirmReply, OperatorConfirmRequest},
    Principal,
};
use tokio::net::TcpListener;

#[path = "choose_folder_tests.rs"]
mod choose_folder;
#[path = "phone_tests.rs"]
mod phones;
#[path = "sample_tests.rs"]
mod samples;
#[path = "switched_off_tests.rs"]
mod switched_off;

const CHANNEL: u16 = 7;
const EPOCH: u32 = 9;
const CALL: u64 = 20;
const CLAUDE: DiscoverableHarness = DiscoverableHarness::ClaudeCode;

fn running<'a>(daemon: &'a Daemon, rig: &Rig) -> (Control<'a>, DuplexStream) {
    let (serving, _) = watch::channel(Serving::Unavailable);
    daemon.running_with_management(Default::default(), serving, rig.reader.clone())
}

async fn bind(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), principal: Principal) {
    let body = json!({
        "op":"route.bind", "route_channel":CHANNEL, "epoch":EPOCH, "principal":principal,
        "identity":{"harness":"claude-code","session":""},
        "target":{"kind":"management_surface","module_id":MODULE_ID},
    });
    bind_as(stream, body).await;
}

async fn bind_as(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), body: Value) {
    send(stream, FrameType::Request, 1, body).await;
    let reply = receive(stream).await;
    assert_eq!(
        (reply.header.ty, reply.header.corr),
        (FrameType::Response, 1),
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
}

async fn call_raw(stream: &mut (impl AsyncWrite + Unpin), corr: u64, body: Vec<u8>) {
    let request = Frame::build(FrameType::Request, flags(), CHANNEL, EPOCH, corr, body).unwrap();
    write_frame(stream, &request).await.unwrap();
}

async fn call(stream: &mut (impl AsyncWrite + Unpin), corr: u64, method: &str, params: Value) {
    call_raw(
        stream,
        corr,
        json!({"method":method, "params":params})
            .to_string()
            .into_bytes(),
    )
    .await;
}

async fn receive(stream: &mut (impl AsyncRead + Unpin)) -> Frame {
    timeout(Duration::from_secs(3), read_frame(stream))
        .await
        .expect("management frame did not arrive")
        .unwrap()
        .unwrap()
}

async fn answer(stream: &mut (impl AsyncRead + Unpin), corr: u64, ty: FrameType) -> Value {
    let got = receive(stream).await;
    assert_eq!(
        (
            got.header.ty,
            got.header.channel,
            got.header.epoch,
            got.header.corr
        ),
        (ty, CHANNEL, EPOCH, corr),
        "{}",
        String::from_utf8_lossy(&got.body)
    );
    serde_json::from_slice(&got.body).unwrap()
}

async fn refusal(stream: &mut (impl AsyncRead + Unpin), corr: u64, code: &str) {
    let got = answer(stream, corr, FrameType::Error).await;
    assert_eq!(got["code"], code, "{got}");
    assert!(
        got["message"].as_str().is_some_and(|s| !s.is_empty()),
        "{got}"
    );
}

async fn question(stream: &mut (impl AsyncRead + Unpin), operation: &str) -> u64 {
    let frame = receive(stream).await;
    assert_eq!(
        (frame.header.ty, frame.header.channel, frame.header.epoch),
        (FrameType::Request, 0, 0),
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    let prompt: OperatorConfirmRequest = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!((prompt.route_channel, prompt.route_epoch), (CHANNEL, EPOCH));
    assert_eq!(prompt.kind, Some(OperatorConfirmKind::Operation));
    assert_eq!(prompt.operation.as_deref(), Some(operation));
    assert!(
        ["Claude Code", "OpenCode", "Pi"]
            .iter()
            .any(|name| prompt.summary.contains(name)),
        "{}",
        prompt.summary
    );
    frame.header.corr
}

async fn approve(stream: &mut (impl AsyncWrite + Unpin), corr: u64) {
    send(
        stream,
        FrameType::Response,
        corr,
        OperatorConfirmReply::confirmed(),
    )
    .await;
}

fn claude() -> Value {
    json!({"harness":"claude-code"})
}

/// The desktop app opens every route under a name of its own. That name isn't a chat's.
#[tokio::test]
async fn an_app_of_the_person_that_names_itself_may_ask_and_a_chat_may_not() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire(None);
    let (_control, mut wire) = running(&daemon, &rig);
    let app = json!({
        "op":"route.bind", "route_channel":CHANNEL, "epoch":EPOCH, "principal":Principal::Direct,
        "identity":{"harness":"alfonso-desktop","session":"alfonso-desktop-4711"},
        "target":{"kind":"management_surface","module_id":MODULE_ID},
    });
    bind_as(&mut wire, app.clone()).await;
    call(&mut wire, CALL, "harness.status", json!({})).await;
    let status = answer(&mut wire, CALL, FrameType::Response).await;
    assert!(status["result"]["harnesses"].is_array(), "{status}");
    call(&mut wire, CALL, "harness.install", claude()).await;
    question(&mut wire, "harness.install").await;

    let scope = subc_protocol::scope::ScopeStamp::new(
        Principal::Direct,
        "a-chat",
        1,
        subc_protocol::scope::ScopeKind::Head,
    );
    let mut chat = app;
    chat["scope"] = json!(scope);
    bind_as(&mut wire, chat).await;
    for operation in ["harness.status", "harness.install", "harness.remove"] {
        call(&mut wire, CALL, operation, claude()).await;
        refusal(&mut wire, CALL, "caller_forbidden").await;
    }
}

#[test]
fn harness_management_manifest_declares_queries_and_mutations() {
    let hello = json!(manifest(None));
    let roles = hello["provides"].as_array().unwrap();
    for (name, kind) in [
        ("harness.status", "query"),
        ("harness.install", "mutate"),
        ("harness.remove", "mutate"),
        ("agent_streams.choose_folder", "mutate"),
    ] {
        let operation = roles
            .iter()
            .filter_map(|role| role["operations"].as_array())
            .flatten()
            .find(|operation| operation["name"] == name)
            .unwrap_or_else(|| panic!("missing management declaration for {name}"));
        assert_eq!(operation["kind"], kind, "{operation}");
    }
}

#[tokio::test]
async fn harness_management_decodes_mutations_before_confirmation_and_never_prompts_for_status() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire(None);
    let (_control, mut wire) = running(&daemon, &rig);
    bind(&mut wire, Principal::Direct).await;
    for op in ["harness.install", "harness.remove"] {
        for (params, code) in [
            (json!({"harness": "unknown"}), "invalid_params"),
            (
                json!({"harness": "claude-code", "extra":true}),
                "invalid_params",
            ),
            (json!(["claude-code"]), "invalid_params"),
        ] {
            call(&mut wire, CALL, op, params).await;
            refusal(&mut wire, CALL, code).await;
        }
        call_raw(
            &mut wire,
            CALL,
            format!(r#"{{"method":"{op}","params":{{"harness":"pi","harness":"claude-code"}}}}"#)
                .into_bytes(),
        )
        .await;
        refusal(&mut wire, CALL, "invalid_params").await;
    }
    call(&mut wire, CALL, "harness.status", json!(null)).await;
    refusal(&mut wire, CALL, "invalid_params").await;
    call(&mut wire, CALL, "harness.status", json!({})).await;
    assert_eq!(
        answer(&mut wire, CALL, FrameType::Response).await,
        json!({"result":{"harnesses":[
            {"harness":"claude-code", "state":"not_installed", "sign_ins":["oauth:anthropic"],
            "can_install":true},
            {"harness":"antigravity", "state":"not_installed", "sign_ins":["antigravity:google"],
            "can_install":true},
            {"harness":"opencode", "state":"not_installed", "sign_ins":[],
            "can_install":false},
            {"harness":"pi", "state":"not_installed", "sign_ins":[], "can_install":false},
        ]}})
    );
}

#[tokio::test]
async fn harness_management_denials_never_start_an_install_or_remove_files() {
    let daemon = Daemon::new();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = Rig::for_wire(Some(&format!(
        "http://{}/claude.tgz",
        server.local_addr().unwrap()
    )));
    let entry = rig.seed_for_wire();
    let (_control, mut wire) = running(&daemon, &rig);
    bind(
        &mut wire,
        Principal::Reserved {
            module_id: "not-the-operator".into(),
        },
    )
    .await;
    call(&mut wire, CALL, "harness.status", json!({})).await;
    refusal(&mut wire, CALL, "caller_forbidden").await;
    for op in ["harness.install", "harness.remove"] {
        call(&mut wire, CALL, op, claude()).await;
        refusal(&mut wire, CALL, "caller_forbidden").await;
        assert!(entry.is_file());
        assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
    }

    bind(&mut wire, Principal::Direct).await;
    for op in ["harness.install", "harness.remove"] {
        call(&mut wire, CALL, op, claude()).await;
        let corr = question(&mut wire, op).await;
        assert!(entry.is_file());
        assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
        send(
            &mut wire,
            FrameType::Error,
            corr,
            ErrorBody::new("operator_declined", "The person declined"),
        )
        .await;
        refusal(&mut wire, CALL, "operator_declined").await;
        assert!(entry.is_file());
        assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
    }
}

#[tokio::test]
async fn harness_management_remove_checks_pins_before_and_after_confirmation() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire(None);
    let entry = rig.seed_for_wire();
    let rollback = entry
        .ancestors()
        .nth(3)
        .unwrap()
        .join("2.1.400/package/claude");
    let (_control, mut wire) = running(&daemon, &rig);
    bind(&mut wire, Principal::Direct).await;

    let pin = || {
        rig.store()
            .selected(CLAUDE, SelectionMode::Launch)
            .unwrap()
            .unwrap()
            .guard
            .unwrap()
    };
    let early_pin = pin();
    call(&mut wire, CALL, "harness.remove", claude()).await;
    refusal(&mut wire, CALL, "busy").await;
    assert!(entry.is_file() && rollback.is_file());
    drop(early_pin);

    call(&mut wire, CALL, "harness.remove", claude()).await;
    let corr = question(&mut wire, "harness.remove").await;
    let late_pin = pin();
    approve(&mut wire, corr).await;
    refusal(&mut wire, CALL, "busy").await;
    assert!(entry.is_file() && rollback.is_file());
    drop(late_pin);

    call(&mut wire, CALL, "harness.remove", claude()).await;
    let corr = question(&mut wire, "harness.remove").await;
    approve(&mut wire, corr).await;
    assert_eq!(
        answer(&mut wire, CALL, FrameType::Response).await,
        json!({"result":{"harness":"claude-code", "state":"not_installed", "sign_ins":["oauth:anthropic"],
            "can_install":true}})
    );
    assert!(!entry.exists() && !rollback.exists());
}

#[tokio::test]
async fn harness_management_bounds_pending_requests() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire(None);
    let (_control, mut wire) = running(&daemon, &rig);
    bind(&mut wire, Principal::Direct).await;
    call(&mut wire, CALL, "harness.install", claude()).await;
    question(&mut wire, "harness.install").await;
    // However often it is asked again, the person has one question to answer.
    for again in CALL + 1..=CALL + QUEUE_CAPACITY as u64 {
        call(&mut wire, again, "harness.install", claude()).await;
        refusal(&mut wire, again, "busy").await;
    }
    assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
}

#[tokio::test]
async fn harness_management_polls_before_download_headers_and_keeps_job_across_resume() {
    let daemon = Daemon::new();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = Rig::for_wire(Some(&format!(
        "http://{}/claude.tgz",
        server.local_addr().unwrap()
    )));
    let (mut control, mut old) = running(&daemon, &rig);
    bind(&mut old, Principal::Direct).await;
    call(&mut old, CALL, "harness.install", claude()).await;
    let corr = question(&mut old, "harness.install").await;
    approve(&mut old, corr).await;
    let installing = json!({"harness":"claude-code", "state":"installing",
        "sign_ins":["oauth:anthropic"], "can_install":true, "received_bytes":0});
    assert_eq!(
        answer(&mut old, CALL, FrameType::Response).await,
        json!({"result":installing})
    );
    // Keep the accepted request open without sending any response headers.
    let pending = receive_download(&server).await;
    call(&mut old, CALL, "harness.status", json!({})).await;
    assert_eq!(
        answer(&mut old, CALL, FrameType::Response).await["result"]["harnesses"][0],
        installing
    );
    call(&mut old, CALL, "harness.remove", claude()).await;
    refusal(&mut old, CALL, "busy").await;

    announce(&mut old, WINDOW).await;
    drop(old);
    let (end, ()) = timeout(Duration::from_secs(8), async {
        tokio::join!(control.wait(None), async {
            let (mut new, corr) = daemon.accept(TOKEN).await;
            send(&mut new, FrameType::HelloAck, corr, &daemon.ack).await;
            bind(&mut new, Principal::Direct).await;
            call(&mut new, CALL, "harness.status", json!({})).await;
            assert_eq!(
                answer(&mut new, CALL, FrameType::Response).await["result"]["harnesses"][0],
                installing
            );
        })
    })
    .await
    .unwrap();
    assert!(!end.restart);
    end.result.unwrap();
    drop(pending);
}
