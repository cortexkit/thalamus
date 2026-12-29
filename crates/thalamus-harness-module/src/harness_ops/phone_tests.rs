//! A paired phone's own routes, as Connected Devices opens them.

use super::{samples::Capture, *};

const VECTORS: &str = "test-vectors/thalamus-harness-install-phone-v1.1";
const OUTPUT: &str = "THALAMUS_HARNESS_INSTALL_PHONE_VECTOR_OUTPUT";
const FINGERPRINT: &str = "5eb94746bbabfdb0835f9ea91fe36f6c";

const COMPUTER_VECTORS: &str = "test-vectors/thalamus-harness-status-computer-v1";
const COMPUTER_OUTPUT: &str = "THALAMUS_HARNESS_STATUS_COMPUTER_VECTOR_OUTPUT";

/// The stamps of a phone that proved its released app, as in Connected Devices' recorded
/// `phone_production` bind. This module declares no `scope-federated`, so it gets no scope.
pub(super) fn phone() -> Value {
    json!({
        "op":"route.bind", "route_channel":CHANNEL, "epoch":EPOCH,
        "principal":{"kind":"reserved", "module_id":"callosum"},
        "identity":{"project_root":"/", "harness":format!("fed-phone:{FINGERPRINT}"),
            "session":"fed-peer-scripted"},
        "target":{"kind":"management_surface", "module_id":MODULE_ID},
        "peer_build":"production",
    })
}

struct Phone {
    wire: DuplexStream,
    capture: Capture,
}

impl Phone {
    async fn ask(&mut self, case: &str, method: &str, params: Value) {
        call(&mut self.wire, CALL, method, params.clone()).await;
        self.capture.body(case, "params", &params);
    }

    async fn reply(&mut self, case: &str, ty: FrameType) -> Value {
        self.reply_of(case, ty, None).await
    }

    /// Records the paths of `rig`'s programs under `/fixture`.
    async fn reply_of(&mut self, case: &str, ty: FrameType, rig: Option<&Rig>) -> Value {
        let mut reply = answer(&mut self.wire, CALL, ty).await;
        if let Some(root) = rig.map(|rig| rig.path("")) {
            samples::remap_paths(&mut reply, root.to_str().unwrap().trim_end_matches('/'));
        }
        self.capture.body(case, "reply", &reply);
        reply
    }
}

#[tokio::test]
async fn a_paired_phone_reads_the_status_and_installs_once_the_person_confirms() {
    let daemon = Daemon::new();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = Rig::for_wire_with_list(samples::list(&format!(
        "http://{}/claude.tgz",
        server.local_addr().unwrap()
    )));
    let (_control, mut wire) = running(&daemon, &rig);
    bind_as(&mut wire, phone()).await;
    let mut phone = Phone {
        wire,
        capture: Capture::default(),
    };

    phone.ask("status", "harness.status", json!({})).await;
    let status = phone.reply("status", FrameType::Response).await;
    assert_eq!(status["result"]["harnesses"][0]["state"], "not_installed");

    // Whatever the confirmation ends with instead of a yes, nothing starts.
    for (case, error) in [
        (
            "install-declined",
            ErrorBody::new("operator_declined", "The person declined"),
        ),
        (
            "install-unconfirmed",
            ErrorBody::new(
                "operator_presence_unavailable",
                "The paired phone could not confirm",
            )
            .with_detail(json!({"reason":"timeout"})),
        ),
    ] {
        phone.ask(case, "harness.install", claude()).await;
        let corr = question(&mut phone.wire, "harness.install").await;
        let code = error.code.clone();
        send(&mut phone.wire, FrameType::Error, corr, error).await;
        let refused = phone.reply(case, FrameType::Error).await;
        assert_eq!(refused["code"], json!(code));
        assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
    }

    for case in ["install", "install-again"] {
        phone.ask(case, "harness.install", claude()).await;
        let corr = question(&mut phone.wire, "harness.install").await;
        approve(&mut phone.wire, corr).await;
        let installing = phone.reply(case, FrameType::Response).await;
        assert_eq!(installing["result"]["state"], "installing", "{installing}");
    }
    // One download serves both.
    let _pending = receive_download(&server).await;
    assert!(
        timeout(Duration::from_millis(200), server.accept())
            .await
            .is_err(),
        "a repeated install started a second download"
    );

    let case = "remove-refused";
    phone.ask(case, "harness.remove", claude()).await;
    let refused = phone.reply(case, FrameType::Error).await;
    assert_eq!(refused["code"], "caller_forbidden");
    phone.capture.finish(VECTORS, OUTPUT);
}

#[tokio::test]
async fn only_a_phone_that_proved_its_released_app_may_ask() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire(None);
    let (_control, mut wire) = running(&daemon, &rig);
    let changed = |path: &str, value: Value| {
        let mut body = phone();
        *body.pointer_mut(path).unwrap() = value;
        body
    };
    let mut without_proof = phone();
    without_proof.as_object_mut().unwrap().remove("peer_build");
    for (who, body) in [
        ("no proof", without_proof),
        ("another build", changed("/peer_build", json!("simulator"))),
        (
            "a computer",
            changed(
                "/identity/harness",
                json!(format!("fed-computer:{FINGERPRINT}")),
            ),
        ),
        (
            "an app without a fingerprint",
            changed("/identity/harness", json!("fed-app:")),
        ),
        (
            "no fingerprint",
            changed("/identity/harness", json!("fed-phone:")),
        ),
        (
            "another module",
            changed("/principal/module_id", json!("prefrontal-core")),
        ),
        (
            "a program",
            changed("/principal", json!({"kind":"unverified"})),
        ),
    ] {
        // The phone's own route first: a new route on its channel must not inherit it.
        bind_as(&mut wire, phone()).await;
        call(&mut wire, CALL, "harness.status", json!({})).await;
        answer(&mut wire, CALL, FrameType::Response).await;
        bind_as(&mut wire, body).await;
        for (operation, params) in [("harness.status", json!({})), ("harness.install", claude())] {
            call(&mut wire, CALL, operation, params).await;
            let got = answer(&mut wire, CALL, FrameType::Error).await;
            assert_eq!(got["code"], "caller_forbidden", "{who}: {got}");
        }
    }

    // The proof opens these two operations and no other of the operator's.
    bind_as(&mut wire, phone()).await;
    for operation in ["agent_streams.restore", "session.retention_apply"] {
        call(&mut wire, CALL, operation, json!({})).await;
        refusal(&mut wire, CALL, "caller_forbidden").await;
    }
    assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None);
}

/// The stamps of the app on a paired computer. A computer can't prove which app it runs.
fn computer() -> Value {
    let mut bind = phone();
    bind["identity"]["harness"] = json!(format!("fed-app:{FINGERPRINT}"));
    bind.as_object_mut().unwrap().remove("peer_build");
    bind
}

#[tokio::test]
async fn a_paired_computer_only_reads_the_status() {
    let daemon = Daemon::new();
    let rig = Rig::for_wire_with_list(samples::list("http://127.0.0.1/claude.tgz"));
    rig.seed_for_wire();
    rig.script("bin/agy.exe", "exit 4");
    let (_control, mut wire) = running(&daemon, &rig);
    bind_as(&mut wire, computer()).await;
    let mut app = Phone {
        wire,
        capture: Capture::default(),
    };

    app.ask("status", "harness.status", json!({})).await;
    let status = app
        .reply_of("status", FrameType::Response, Some(&rig))
        .await;
    let rows = status["result"]["harnesses"].as_array().unwrap();
    let states: Vec<_> = rows.iter().map(|row| row["state"].clone()).collect();
    assert_eq!(
        json!(states),
        json!(["ready", "failed", "not_installed", "not_installed"]),
        "{status}"
    );

    for (case, operation, params) in [
        ("install-refused", "harness.install", claude()),
        ("remove-refused", "harness.remove", claude()),
        (
            "choose-folder-refused",
            "agent_streams.choose_folder",
            json!({}),
        ),
        ("restore-refused", "agent_streams.restore", json!({})),
    ] {
        app.ask(case, operation, params).await;
        let refused = app.reply(case, FrameType::Error).await;
        assert_eq!(refused["code"], "caller_forbidden", "{case}");
    }

    // A stamp that names a released app doesn't give a computer more.
    let mut stamped = computer();
    stamped["peer_build"] = json!("production");
    bind_as(&mut app.wire, stamped).await;
    call(&mut app.wire, CALL, "harness.install", claude()).await;
    refusal(&mut app.wire, CALL, "caller_forbidden").await;
    app.capture.finish(COMPUTER_VECTORS, COMPUTER_OUTPUT);
}
