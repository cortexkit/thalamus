use super::super::{flags, manifest, serve_from, Health, Serving};
use super::*;
use crate::runner::{stand_in, tests::send};
use serde_json::json;
use subc_protocol::Principal;
use tokio::{io::DuplexStream, task::JoinHandle, time::timeout};

const CHANNEL: u16 = 7;
const EPOCH: u32 = 9;
const CALL: u64 = 10;

struct Daemon {
    client: DuplexStream,
    outgoing: mpsc::Receiver<Frame>,
    task: JoinHandle<Result<(), Error>>,
}

impl Daemon {
    async fn connect(serving: Serving, principal: Principal, session: &str) -> Self {
        let (startup, watched) = tokio::sync::watch::channel(serving);
        let (client, mut server) = tokio::io::duplex(8192);
        let (tx, outgoing) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            let _startup = startup;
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
        let mut daemon = Self {
            client,
            outgoing,
            task,
        };
        let scope = (!session.is_empty()).then(|| {
            subc_protocol::scope::ScopeStamp::new(
                principal.clone(),
                "bound-head",
                1,
                subc_protocol::scope::ScopeKind::Head,
            )
        });
        daemon
            .send(
                FrameType::Request,
                0,
                0,
                1,
                json!({
                    "op":"route.bind", "route_channel": CHANNEL, "epoch": EPOCH,
                    "principal": principal, "identity":{"harness":"opencode2","session":session},
                    "scope": scope,
                    "target":{"kind":"management_surface","module_id":crate::MODULE_ID}
                }),
            )
            .await;
        assert_eq!(daemon.receive().await.header.ty, FrameType::Response);
        daemon
    }

    async fn send(&mut self, ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) {
        let body = if matches!(ty, FrameType::Cancel | FrameType::Ping) {
            vec![]
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let frame = Frame::build(ty, flags(), channel, epoch, corr, body).unwrap();
        subc_transport::write_frame(&mut self.client, &frame)
            .await
            .unwrap();
    }

    async fn receive(&mut self) -> Frame {
        timeout(Duration::from_secs(60), self.outgoing.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn call(&mut self, op: &str, params: Value) {
        self.send(
            FrameType::Request,
            CHANNEL,
            EPOCH,
            CALL,
            json!({"method":op,"params":params}),
        )
        .await;
    }

    /// Ask for `op` on the bound route under the correlation `corr`.
    async fn ask(&mut self, corr: u64, op: &str, params: &Value) {
        let body = json!({"method": op, "params": params});
        self.send(FrameType::Request, CHANNEL, EPOCH, corr, body)
            .await;
    }

    async fn answer_to(&mut self, corr: u64, ty: FrameType) -> Value {
        let frame = self.receive().await;
        assert_eq!((frame.header.corr, frame.header.ty), (corr, ty));
        serde_json::from_slice(&frame.body).unwrap()
    }

    async fn question(&mut self, op: &str, target: &str) -> u64 {
        let frame = self.receive().await;
        assert_eq!(
            frame.header.ty,
            FrameType::Request,
            "{op} reached its handler before asking for confirmation"
        );
        assert_eq!((frame.header.channel, frame.header.epoch), (0, 0));
        let request: OperatorConfirmRequest = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(
            (request.route_channel, request.route_epoch),
            (CHANNEL, EPOCH)
        );
        assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
        assert_eq!(request.operation.as_deref(), Some(op));
        assert!(
            request.summary.contains(target),
            "{} does not name {target}",
            request.summary
        );
        frame.header.corr
    }

    async fn approve(&mut self, corr: u64) {
        self.send(
            FrameType::Response,
            0,
            0,
            corr,
            json!(OperatorConfirmReply::confirmed()),
        )
        .await;
    }

    async fn reply(&mut self, ty: FrameType) -> Value {
        let frame = self.receive().await;
        assert_eq!(
            (frame.header.channel, frame.header.epoch, frame.header.corr),
            (CHANNEL, EPOCH, CALL)
        );
        assert_eq!(
            frame.header.ty,
            ty,
            "{}",
            String::from_utf8_lossy(&frame.body)
        );
        serde_json::from_slice(&frame.body).unwrap()
    }

    async fn disconnect(self) {
        drop(self.client);
        timeout(Duration::from_secs(60), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[test]
fn operator_confirmation_never_declares_installs_and_removals_as_routine() {
    let advertised = json!(manifest(None));
    assert_eq!(
        advertised["confirm_operations"],
        json!(["scenario.copy", "harness.install", "harness.remove"])
    );
    assert_eq!(advertised["routine_operations"], json!(["scenario.copy"]));
}

/// Four different operations may wait for the person, each once. One more is refused at once
/// and says why, and there is room again when a question is answered. The module's health and
/// other callers' reads go on meanwhile.
#[tokio::test]
async fn open_questions_are_few_and_hold_up_nothing_else() {
    let mut daemon = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    let chat = json!({"session_ref": "chat"});
    let copy = json!({"session": "chat"});
    let repair = json!({"session_ref": "chat", "ordinals": [2], "apply": true});
    let waiting = [
        ("agent_streams.restore", json!({})),
        ("harness_move.abort", chat.clone()),
        ("harness_move.reset_destination", chat),
        ("scenario.copy", copy.clone()),
    ];
    let mut questions = Vec::new();
    for (at, (op, params)) in waiting.iter().enumerate() {
        daemon.ask(20 + at as u64, op, params).await;
        questions.push(daemon.question(op, "").await);
        // Asked again, it isn't put to the person a second time.
        daemon.ask(40, op, params).await;
        let refused = daemon.answer_to(40, FrameType::Error).await;
        assert_eq!(refused["code"], "busy", "{refused}");
        let why = refused["message"].as_str().unwrap();
        assert!(why.contains(op) && why.contains("already waits"), "{why}");
        assert_eq!(refused["detail"]["reason"], "already_asking");
    }
    let fifth = crate::repair_hidden_pi_replies::OPERATION;
    daemon.ask(41, fifth, &repair).await;
    let refused = daemon.answer_to(41, FrameType::Error).await;
    assert_eq!(refused["code"], "busy", "{refused}");
    let why = refused["message"].as_str().unwrap();
    assert!(why.contains("4 other operations"), "{why}");
    assert_eq!(refused["detail"]["reason"], "too_many_questions");

    let health = json!({"op": "health.check"});
    daemon.send(FrameType::Request, 0, 0, 42, health).await;
    let frame = daemon.receive().await;
    assert_eq!(
        (frame.header.corr, frame.header.ty),
        (42, FrameType::Response)
    );

    daemon.approve(questions[3]).await;
    daemon.answer_to(23, FrameType::Error).await;
    daemon.ask(43, fifth, &repair).await;
    daemon.question(fifth, "chat").await;
    daemon.disconnect().await;
}

/// While the module starts, reads of stored events wait for it. However many there are, the
/// daemon's health check is answered, and an operator's action gets its question.
#[tokio::test]
async fn reads_waiting_for_the_start_hold_up_nothing_else() {
    let mut daemon = Daemon::connect(Serving::Starting, Principal::Direct, "").await;
    let read = json!({"event_name": "message_finished", "event_key": "key"});
    for corr in 100..164 {
        daemon.ask(corr, "events_get", &read).await;
    }
    daemon.ask(200, "events_get", &read).await;
    let refused = daemon.answer_to(200, FrameType::Error).await;
    assert_eq!(refused["code"], "busy", "every place for reads is taken");
    let health = json!({"op": "health.check"});
    for corr in 201..204 {
        daemon
            .send(FrameType::Request, 0, 0, corr, health.clone())
            .await;
        let frame = daemon.receive().await;
        assert_eq!(
            (frame.header.corr, frame.header.ty),
            (corr, FrameType::Response)
        );
    }
    daemon.ask(204, "agent_streams.restore", &json!({})).await;
    daemon.question("agent_streams.restore", "").await;
}

#[tokio::test]
async fn repair_hidden_pi_online_refuses_non_operator_routes() {
    let op = crate::repair_hidden_pi_replies::OPERATION;
    for (principal, session) in [
        (
            Principal::Reserved {
                module_id: "example".into(),
            },
            "",
        ),
        (Principal::Direct, "bound-chat"),
    ] {
        let mut daemon = Daemon::connect(Serving::Unavailable, principal, session).await;
        for apply in [false, true] {
            daemon
                .call(
                    op,
                    json!({"session_ref":"chat","ordinals":[2],"apply":apply}),
                )
                .await;
            assert_eq!(
                daemon.reply(FrameType::Error).await["code"],
                "caller_forbidden"
            );
        }
        daemon.disconnect().await;
    }
}

#[tokio::test]
async fn repair_hidden_pi_online_apply_requires_confirmation_but_check_does_not() {
    let op = crate::repair_hidden_pi_replies::OPERATION;
    let mut daemon = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    daemon
        .call(op, json!({"session_ref":"chat","ordinals":[2]}))
        .await;
    assert_eq!(daemon.reply(FrameType::Error).await["code"], "unavailable");

    let params = json!({"session_ref":"chat","ordinals":[2],"apply":true});
    daemon.call(op, params.clone()).await;
    let prompt = daemon.question(op, "chat").await;
    daemon
        .send(
            FrameType::Error,
            0,
            0,
            prompt,
            json!({"code":"operator_presence_unavailable","message":"Cannot show prompt"}),
        )
        .await;
    assert_eq!(
        daemon.reply(FrameType::Error).await["code"],
        "operator_presence_unavailable"
    );

    daemon.call(op, params).await;
    let prompt = daemon.question(op, "chat").await;
    daemon.approve(prompt).await;
    assert_eq!(daemon.reply(FrameType::Error).await["code"], "unavailable");
    daemon.disconnect().await;
}

#[test]
fn operator_confirmation_summary_keeps_hostile_identifiers_on_one_line() {
    let id = format!("ses_\n\u{202e}{}", "a".repeat(200));
    let body = json!({"params":{"session": id}});
    let summary = summary("scenario.copy", body.to_string().as_bytes());
    assert!(summary.starts_with(r#"Copy the completed history of OpenCode chat "ses_\n\u{202e}"#));
    assert!(summary.ends_with("…\""));
    assert!(summary.chars().count() <= 200);
    assert!(!summary.contains(['\n', '\u{202e}']));
}

#[tokio::test(start_paused = true)]
async fn operator_confirmation_times_out_and_withdraws_the_question() {
    let mut daemon = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    daemon
        .call("scenario.copy", json!({"session":"ses_original"}))
        .await;
    let prompt = daemon.question("scenario.copy", "ses_original").await;
    tokio::time::advance(Duration::from_secs(290)).await;
    let cancel = daemon.receive().await;
    assert_eq!(
        (cancel.header.ty, cancel.header.channel, cancel.header.corr),
        (FrameType::Cancel, 0, prompt)
    );
    let refusal = daemon.reply(FrameType::Error).await;
    assert_eq!(refusal["code"], "operator_presence_unavailable");
    assert_eq!(refusal["detail"]["reason"], "not_answered_in_time");
    daemon.disconnect().await;
}

#[tokio::test]
async fn prefrontal_session_bound_move_requests_never_ask_for_operator_confirmation() {
    let rig = stand_in::fixture();
    let serving = Serving::Ready {
        runner: rig.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    };
    let mut daemon = Daemon::connect(serving, stand_in::owner().principal.unwrap(), "s1").await;
    daemon.call("harness_move.abort", json!({})).await;
    assert_eq!(
        daemon.reply(FrameType::Response).await,
        json!({"result":{"aborted":false}})
    );
    daemon.disconnect().await;
}

#[tokio::test]
async fn retired_harness_move_translate_is_an_invalid_method_on_management_routes() {
    let rig = stand_in::fixture();
    let serving = Serving::Ready {
        runner: rig.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    };
    for (principal, session) in [
        (stand_in::owner().principal.unwrap(), "s1"),
        (Principal::Direct, ""),
    ] {
        let mut daemon = Daemon::connect(serving.clone(), principal, session).await;
        let mut params = json!({"to":"claude-code", "session_name":"next",
            "model":{"provider":"anthropic","model":"test"}, "through_mid":"last"});
        if session.is_empty() {
            params["session_ref"] = json!("opencode2:s1");
        }
        for body in [
            json!({"method":"harness_move.translate", "params":params}),
            json!({"method":"harness_move.translate"}),
            json!({"method":"harness_move.translate", "params":42}),
        ] {
            daemon
                .send(FrameType::Request, CHANNEL, EPOCH, CALL, body)
                .await;
            let refused = daemon.reply(FrameType::Error).await;
            assert_eq!(refused["code"], "invalid_params", "{refused}");
            assert_eq!(refused["detail"]["field"], "method", "{refused}");
        }
        daemon.disconnect().await;
    }
}

#[tokio::test]
async fn operator_confirmation_is_withdrawn_on_caller_cancel_and_cannot_be_reused() {
    let op = "scenario.copy";
    let params = json!({"session":"ses_original"});
    let mut daemon = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    daemon.call(op, params.clone()).await;
    let abandoned = daemon.question(op, "ses_original").await;
    daemon
        .send(FrameType::Cancel, CHANNEL, EPOCH, CALL, Value::Null)
        .await;
    let cancel = daemon.receive().await;
    assert_eq!(
        (
            cancel.header.ty,
            cancel.header.channel,
            cancel.header.epoch,
            cancel.header.corr
        ),
        (FrameType::Cancel, 0, 0, abandoned)
    );
    assert_eq!(
        daemon.reply(FrameType::Error).await["code"],
        "operator_declined"
    );

    daemon.call(op, params).await;
    let pending = daemon.question(op, "ses_original").await;
    assert_ne!(abandoned, pending);
    daemon.approve(abandoned).await;
    daemon.send(FrameType::Error, 0, 0, pending, json!({"code":"operator_presence_unavailable","message":"Cannot show prompt","detail":{"reason":"no_presence"}})).await;
    let refusal = daemon.reply(FrameType::Error).await;
    assert_eq!(refusal["code"], "operator_presence_unavailable");
    assert_eq!(refusal["detail"]["reason"], "no_presence");
    daemon.disconnect().await;
}

#[tokio::test]
async fn operator_confirmation_from_an_old_control_connection_cannot_approve_after_reconnect() {
    let op = "scenario.copy";
    let params = json!({"session":"ses_original"});
    let mut previous = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    previous.call(op, params.clone()).await;
    let abandoned = previous.question(op, "ses_original").await;
    previous.disconnect().await;

    // The resumed connection can reuse the caller's channel, epoch, and correlation.
    let mut resumed = Daemon::connect(Serving::Unavailable, Principal::Direct, "").await;
    resumed.call(op, params).await;
    let pending = resumed.question(op, "ses_original").await;
    assert_ne!(abandoned, pending);
    resumed.approve(abandoned).await;
    resumed.send(FrameType::Ping, 0, 0, 2, Value::Null).await;
    assert_eq!(resumed.receive().await.header.ty, FrameType::Pong);
    resumed
        .send(
            FrameType::Response,
            0,
            0,
            pending,
            json!({"op":"operator.confirm","outcome":"unknown"}),
        )
        .await;
    assert_eq!(
        resumed.reply(FrameType::Error).await["code"],
        "operator_presence_unavailable"
    );
    resumed.disconnect().await;
}

#[tokio::test]
async fn operator_writes_require_confirmation_on_the_callers_route() {
    let rig = stand_in::fixture();
    rig.runner.set_harness_move_root(rig._dir.path().to_owned());
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let session_record = || json!(rig.runner.session(&reference).unwrap().unwrap());
    rig.call(&owner, "session.send", send("hello", "first"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
    let restorer = crate::agent_streams::Restorer::new(
        rig.store.clone(),
        Arc::new(crate::agent_streams::stand_in::StandInDoor::default()),
        &rig.runner,
        None,
    )
    .unwrap();
    let serving = Serving::Ready {
        runner: rig.runner.clone(),
        events: None,
        restorer: Some(Arc::new(restorer)),
        #[cfg(feature = "test-support")]
        opencode2: None,
    };
    let requests = [
        (
            "agent_streams.restore",
            json!({"sessions":[reference]}),
            reference.as_str(),
            FrameType::Response,
            "/result/sessions/0/refused/code",
            json!("agent_stream_unknown_session"),
        ),
        (
            "session.retention_apply",
            json!({"owner":owner.principal,"sessions":[reference],"policy":{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}}),
            reference.as_str(),
            FrameType::Response,
            "/result/sessions/0/outcome",
            json!("applied"),
        ),
        (
            "harness_move.abort",
            json!({"session_ref":reference}),
            reference.as_str(),
            FrameType::Response,
            "/result/aborted",
            json!(false),
        ),
        (
            "harness_move.reset_destination",
            json!({"session_ref":reference,"source_ref":reference}),
            reference.as_str(),
            FrameType::Error,
            "/message",
            json!("source and destination must be different sessions"),
        ),
        (
            "scenario.copy",
            json!({"session":"ses_original"}),
            "ses_original",
            FrameType::Error,
            "/message",
            json!("scenario copying needs billing publication"),
        ),
    ];
    let mut daemon = Daemon::connect(serving, Principal::Direct, "").await;
    for (op, params, target, ty, field, expected) in requests {
        daemon.call(op, params.clone()).await;
        let prompt = daemon.question(op, target).await;
        daemon.send(FrameType::Error, 0, 0, prompt, json!({"code":"operator_declined","message":"The person declined","detail":{"reason":"person"}})).await;
        let refusal = daemon.reply(FrameType::Error).await;
        assert_eq!(refusal["code"], "operator_declined", "{op}");
        assert_eq!(refusal["detail"]["reason"], "person", "{op}");
        if op == "session.retention_apply" {
            assert!(session_record().get("retention_policy").is_none());
        }

        daemon.call(op, params).await;
        let prompt = daemon.question(op, target).await;
        daemon.approve(prompt).await;
        let actual = daemon.reply(ty).await;
        assert_eq!(actual.pointer(field), Some(&expected), "{op}: {actual}");
    }
    assert_eq!(
        session_record()["retention_policy"]["policy"]["keep"]["days"],
        7
    );
    daemon.disconnect().await;
}
