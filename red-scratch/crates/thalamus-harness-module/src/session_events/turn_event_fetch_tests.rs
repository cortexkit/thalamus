use crate::runner::stand_in::{fixture_for, Fixture};
use crate::session_events::{Notice, Publisher, Unreported};
use crate::wire::{serve_from, Serving};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::{scope::ScopeStamp, Flags, Frame, FrameType, Principal, Priority};
use subc_transport::write_frame;
use thalamus_harness::contract::{
    AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality, SessionId, TurnId,
    TurnOutcome,
};
use thalamus_harness::session_events::{from_adapter_event, Observation, Scope, SessionBinding};

const SESSION: &str = "turn-event-demo";
const ASTROCYTE: &str = "astrocyte";
const UNLISTED: &str = "unlisted-test-module";

struct Rig {
    fixture: Fixture,
    publisher: Arc<Publisher>,
    started: Notice,
    ended: Notice,
    idle: Notice,
}

fn module(id: &str) -> Principal {
    Principal::Reserved {
        module_id: id.into(),
    }
}

impl Rig {
    fn new() -> Self {
        let fixture = fixture_for("pi");
        let publisher = Publisher::open(fixture.store.clone(), &Unreported).unwrap();
        let scope = crate::management::SessionScope {
            owner: module("prefrontal-core"),
            scope_ref: "demo-scope".into(),
            epoch: 1,
            project_id: None,
        };
        let binding = SessionBinding::new(
            crate::MODULE_ID,
            HarnessIdentity::Pi,
            SESSION,
            Some(Scope::new("reserved:prefrontal-core", "demo-scope", 1).unwrap()),
        )
        .unwrap();
        let notice = |sequence, at_ms, kind| {
            let event = from_adapter_event(
                &binding,
                &AdapterEvent {
                    session: SessionId(SESSION.into()),
                    sequence,
                    quality: Quality::Strong,
                    source: FactSource::Protocol,
                    kind,
                },
                &Observation {
                    at_ms,
                    ..Observation::default()
                },
            )
            .unwrap();
            let notice = Notice::new(&event, Some("demo-agent".into()), Some(scope.clone()));
            publisher.bodies.save(&notice, crate::now().0).unwrap();
            notice
        };
        let turn_id = TurnId("demo-turn".into());
        let started = notice(
            1,
            1_000,
            AdapterEventKind::TurnStarted {
                turn_id: turn_id.clone(),
            },
        );
        let ended = notice(
            2,
            1_500,
            AdapterEventKind::TurnEnded {
                turn_id,
                outcome: TurnOutcome::Succeeded,
            },
        );
        let idle = notice(3, 1_600, AdapterEventKind::Idle);
        Self {
            fixture,
            publisher,
            started,
            ended,
            idle,
        }
    }

    async fn fetch(
        &self,
        principal: Principal,
        session: Option<&str>,
        scope: Option<&ScopeStamp>,
        key: &str,
        event_name: &str,
    ) -> Frame {
        let identity = match session {
            Some(session) => subc_protocol::BindIdentity::new("pi", session),
            None => subc_protocol::BindIdentity::new("ck", ""),
        };
        let bind = json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "principal":principal, "identity":identity, "scope":scope,
            "target":{"kind":"management_surface", "module_id":crate::MODULE_ID},
        });
        self.fetch_on_bind(bind.to_string().into_bytes(), (7, 1), key, event_name)
            .await
    }

    async fn fetch_on_bind(
        &self,
        bind: Vec<u8>,
        (route_channel, route_epoch): (u16, u32),
        key: &str,
        event_name: &str,
    ) -> Frame {
        let serving = Serving::Ready {
            runner: self.fixture.runner.clone(),
            events: Some(self.publisher.clone()),
            restorer: None,
            #[cfg(feature = "test-support")]
            opencode2: None,
        };
        let (_startup, watched) = tokio::sync::watch::channel(serving);
        let (mut daemon, mut control) = tokio::io::duplex(8192);
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            serve_from(
                &mut control,
                &tx,
                Arc::default(),
                watched,
                &crate::drain::Drain::default(),
                None,
                None,
            )
            .await
        });
        let request = json!({"method":"events_get", "params":{
            "event_key":key, "event_name":event_name, "version":1,
        }});
        let mut reply = None;
        for (channel, epoch, corr, body) in [
            (0, 0, 1, bind),
            (
                route_channel,
                route_epoch,
                2,
                request.to_string().into_bytes(),
            ),
        ] {
            let frame = Frame::build(
                FrameType::Request,
                Flags::new(false, Priority::Passive, false),
                channel,
                epoch,
                corr,
                body,
            )
            .unwrap();
            write_frame(&mut daemon, &frame).await.unwrap();
            let answer: Frame = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("management request timed out")
                .unwrap();
            assert_eq!(answer.header.channel, channel);
            assert_eq!(answer.header.epoch, epoch);
            assert_eq!(answer.header.corr, corr);
            if channel == 0 {
                assert_eq!(
                    answer.header.ty,
                    FrameType::Response,
                    "route.bind refused: {}",
                    String::from_utf8_lossy(&answer.body)
                );
            } else {
                reply = Some(answer);
            }
        }
        drop(daemon);
        task.await.unwrap().unwrap();
        reply.unwrap()
    }

    async fn fetch_as_module(&self, module_id: &str, notice: &Notice) -> Frame {
        self.fetch(
            module(module_id),
            None,
            None,
            &notice.event_key,
            &notice.event_name,
        )
        .await
    }
}

fn assert_admitted(reply: &Frame, notice: &Notice) {
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}: {}",
        notice.event_name,
        String::from_utf8_lossy(&reply.body)
    );
    let value: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        value,
        json!({"result": {
            "body":notice.body, "digest":notice.digest, "event_key":notice.event_key,
            "event_name":notice.event_name, "published_at":null,
        }})
    );
    let headers = notice.headers();
    assert_eq!(headers["Nats-Msg-Id"], value["result"]["event_key"]);
    assert_eq!(headers["Ck-Content-Digest"], value["result"]["digest"]);
    let body = value["result"]["body"].as_str().unwrap();
    assert_eq!(
        headers["Ck-Content-Digest"],
        format!("{:x}", Sha256::digest(body))
    );
    let body: Value = serde_json::from_str(body).unwrap();
    assert_eq!(headers["session_ref"], body["session_ref"]);
    assert_eq!(headers["agent"], "demo-agent");
}

fn assert_not_visible(reply: &Frame) {
    assert_eq!(reply.header.ty, FrameType::Error, "{:?}", reply.body);
    let value: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        value,
        json!({"code":"event_not_visible","message":"event not visible"})
    );
}

fn check_sample(name: &str, reply: &Frame) {
    let actual = format!("{}\n", std::str::from_utf8(&reply.body).unwrap());
    if std::env::var_os("THALAMUS_RECORD_TURN_EVENT_FETCH").is_some() {
        println!("{name}: {actual}");
        return;
    }
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-turn-event-fetch-v1");
    assert_eq!(
        actual,
        std::fs::read_to_string(root.join(name)).unwrap(),
        "{name}"
    );
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let line = format!("{:x}  {name}", Sha256::digest(&actual));
    assert!(sums.lines().any(|entry| entry == line), "{name} checksum");
}

#[tokio::test]
async fn listed_reader_fetches_turn_started_without_a_session_binding() {
    let rig = Rig::new();
    let reply = rig.fetch_as_module(ASTROCYTE, &rig.started).await;
    assert_admitted(&reply, &rig.started);
    check_sample("turn-started.json", &reply);
}

#[tokio::test]
async fn listed_reader_fetches_turn_ended_with_an_unrelated_bind_identity() {
    let rig = Rig::new();
    let reply = rig
        .fetch(
            module(ASTROCYTE),
            Some("other-session"),
            None,
            &rig.ended.event_key,
            "turn_ended",
        )
        .await;
    assert_admitted(&reply, &rig.ended);
    check_sample("turn-ended.json", &reply);
}

#[tokio::test]
async fn listed_reader_fetches_turn_ended_on_legacy_project_bind() {
    let rig = Rig::new();
    // Older binds include project_root and omit the scope member when unscoped.
    let bind = br#"{"op":"route.bind","route_channel":1,"epoch":1,"target":{"kind":"management_surface","module_id":"thalamus-harness"},"identity":{"project_root":"/","harness":"astrocyte","session":"runs-reader"},"principal":{"kind":"reserved","module_id":"astrocyte"}}"#;
    let reply = rig
        .fetch_on_bind(bind.to_vec(), (1, 1), &rig.ended.event_key, "turn_ended")
        .await;
    assert_admitted(&reply, &rig.ended);
}

#[tokio::test]
async fn unlisted_module_gets_the_same_refusal_as_an_unknown_key() {
    let rig = Rig::new();
    let refused = rig.fetch_as_module(UNLISTED, &rig.started).await;
    assert_not_visible(&refused);
    let missing = rig
        .fetch(module(UNLISTED), None, None, "no-such-key", "turn_started")
        .await;
    assert_eq!(refused.body, missing.body);

    // The key exists and can be fetched on the same kind of route by a listed reader.
    let allowed = rig.fetch_as_module(ASTROCYTE, &rig.started).await;
    assert_admitted(&allowed, &rig.started);
    check_sample("unlisted-module.json", &refused);
}

#[tokio::test]
async fn unlisted_kind_gets_the_same_refusal_as_an_unknown_key() {
    let rig = Rig::new();
    let refused = rig.fetch_as_module(ASTROCYTE, &rig.idle).await;
    assert_not_visible(&refused);
    let missing = rig
        .fetch(module(ASTROCYTE), None, None, "no-such-key", "idle")
        .await;
    assert_eq!(refused.body, missing.body);
    let wrong_name = rig
        .fetch(
            module(ASTROCYTE),
            None,
            None,
            &rig.idle.event_key,
            "turn_started",
        )
        .await;
    assert_eq!(wrong_name.header.ty, FrameType::Error);
    assert_eq!(
        wrong_name.body, refused.body,
        "the requested name grants no access"
    );

    let stamp = super::stamp(Some("demo-agent"), None);
    let scoped = rig
        .fetch(
            module(UNLISTED),
            Some(SESSION),
            Some(&stamp),
            &rig.idle.event_key,
            "idle",
        )
        .await;
    assert_admitted(&scoped, &rig.idle);

    // The same unstamped reader can fetch the listed kind.
    let allowed = rig.fetch_as_module(ASTROCYTE, &rig.started).await;
    assert_admitted(&allowed, &rig.started);
    check_sample("unlisted-kind.json", &refused);
}
