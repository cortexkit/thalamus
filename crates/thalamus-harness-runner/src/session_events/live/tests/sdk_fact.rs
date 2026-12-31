use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex as StdMutex,
    },
};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, connection_file, read_frame, write_frame, ConnectionInfo, Endpoint,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
mod peer;
static SERIAL: Mutex<()> = Mutex::const_new(());
struct Packet {
    subject: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    ack: tokio::sync::oneshot::Sender<()>,
}

struct Peers {
    live: Arc<LiveBus>,
    received: tokio::sync::mpsc::Receiver<Packet>,
    _root: tempfile::TempDir,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    issued: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
    late: Arc<StdMutex<Option<peer::Record>>>,
}
impl Drop for Peers {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

// Only the transport peers are fake: publishers and readers use the real SDK.
async fn peers_for(module: &'static str) -> Peers {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let (sent, received) = tokio::sync::mpsc::channel(16);
    let late = Arc::new(StdMutex::new(None));
    let connections = Arc::new(AtomicUsize::new(0));
    let nats = tokio::spawn(peer::nats(
        listener,
        sent,
        late.clone(),
        connections.clone(),
    ));
    let issued = Arc::new(AtomicUsize::new(0));
    let issues = issued.clone();
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: 1,
        wire_version: Some(subc_protocol::PROTOCOL_VERSION),
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: subc_transport::generate_key().unwrap(),
        daemon_id: subc_transport::generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.49.3".into(),
    };
    let path = root.path().join("connection.json");
    connection_file::write_atomic(&path, &info).unwrap();
    let daemon = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let mut channel = 6;
        while let Ok(Some(request)) = read_frame(&mut peer).await {
            if request.header.ty != FrameType::Request {
                continue;
            }
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let answer = if request.header.channel == 0 {
                match body["op"].as_str().unwrap() {
                    "server.describe" => {
                        json!({"op":"server.describe","protocol_ver":2,"subc_ops":["route.open"],"capabilities":[],"connected_clients":1})
                    }
                    "route.open" => {
                        assert_eq!(body["target"]["module_id"], "ckbus");
                        channel += 1;
                        json!({"op":"route.open","route_channel":channel,"route_epoch":1})
                    }
                    other => panic!("unexpected control request {other}"),
                }
            } else {
                match body["method"].as_str().unwrap() {
                    "ckbus.credential" => {
                        issues.fetch_add(1, Ordering::SeqCst);
                        json!({"result":{"jwt":"fake-jwt","exp":crate::now().0 / 1000 + 900,"acct":"acct1","server_url":address,"inbox_prefix":"_INBOX.fake-public","credential_public":"fake-public"}})
                    }
                    "ckbus.nonce_sign" => {
                        json!({"result":{"signature_b64":STANDARD.encode([7u8;64])}})
                    }
                    other => panic!("unexpected bus credential request {other}"),
                }
            };
            let answer = Frame::build(
                FrameType::Response,
                Flags(0),
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                serde_json::to_vec(&answer).unwrap(),
            )
            .unwrap();
            if write_frame(&mut peer, &answer).await.is_err() {
                break;
            }
        }
    });
    let consumer = Arc::new(
        SubcConsumer::connect(&path, ConsumerOptions::default())
            .await
            .unwrap(),
    );
    let live = Arc::new(LiveBus::new(path, module));
    *live.consumer.lock().await = Some(consumer);
    Peers {
        live,
        received,
        _root: root,
        tasks: vec![nats, daemon],
        issued,
        connections,
        late,
    }
}

/// Capture real SDK envelopes, including every header, and hold each publish ack.
#[tokio::test]
async fn sdk_route_facts_preserve_observation_report_and_pinned_sample_envelopes() {
    let _serial = SERIAL.lock().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut peers = peers_for(crate::MODULE_ID).await;
        let facts = FactBus::new(peers.live.clone());
        let store = crate::routing::tests::scratch_store("sdk-route-facts");
        let publisher = crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT).unwrap();
        let observation = br#"{"op":"route.account_observe","params":{"admission_id":"admission-1","attempt_outcome":{"status":"served"},"credential_id":"credential-1","event_id":"observation-1","headers":{"anthropic-ratelimit-unified-5h-reset":"1794801910","anthropic-ratelimit-unified-5h-utilization":"0.42","anthropic-ratelimit-unified-7d-reset":"1794888310","anthropic-ratelimit-unified-7d-utilization":"0.18"},"kind":"attempt","run_id":"run-1","served_account_id":"account-1"}}"#;
        let report = br#"{"op":"route.report","params":{"decision_id":"decision-1","delivery_key":"delivery-1","outcome":"served"}}"#;
        let sample = include_bytes!("../../../../../thalamus-harness-module/test-vectors/bus-route-fact-v1/typed-success.json");
        let cases: [(&str, &str, &[u8]); 3] = [
            ("observation", "observation-1", observation),
            ("report", "decision-1:delivery-1", report),
            ("typed-success", "admission-1:1:attempt", sample),
        ];
        store.with_conn_fenced(|tx| {
            for (_, id, body) in cases {
                let decoded: Value = serde_json::from_slice(body).unwrap();
                crate::fact_events::route(tx, id, decoded["op"].as_str().unwrap(), &decoded["params"])?;
            }
            Ok(())
        }).unwrap();
        let publishing = tokio::spawn(async move {
            assert!(publisher.flush_batch(&facts).await);
            assert_eq!(publisher.snapshot()["pending"], 0);
        });
        for (name, id, expected_body) in cases {
            let packet = peers.received.recv().await.unwrap();
            assert_eq!(packet.subject, "ck.acct1.event.thalamus-harness.route_fact.v1");
            assert_eq!(packet.body, expected_body, "{name} body bytes changed");
            let expected_headers = vec![
                ("Ck-Content-Digest".into(), {
                    use sha2::{Digest, Sha256};
                    format!("{:x}", Sha256::digest(expected_body))
                }),
                ("Nats-Msg-Id".into(), id.into()),
            ];
            assert_eq!(packet.headers, expected_headers, "{name} full header set changed");
            assert!(!publishing.is_finished(), "an unacknowledged fact was reported published");
            // An explicit output directory records only synthetic SDK socket bytes.
            if let Some(output) = std::env::var_os("THALAMUS_ROUTE_FACT_SAMPLE_DIR") {
                let output = std::path::PathBuf::from(output);
                std::fs::write(output.join(format!("{name}.json")), &packet.body).unwrap();
                let envelope = json!({"subject":packet.subject,"headers":packet.headers.into_iter().collect::<BTreeMap<_, _>>()});
                std::fs::write(output.join(format!("{name}.envelope.json")), serde_json::to_vec_pretty(&envelope).unwrap()).unwrap();
            }
            packet.ack.send(()).unwrap();
        }
        publishing.await.unwrap();

    }).await.expect("the SDK route-fact publication did not finish");
}

#[tokio::test]
async fn sdk_fact_bus_refuses_other_event_kinds_before_connecting() {
    let live = Arc::new(LiveBus::new(PathBuf::from("unused"), crate::MODULE_ID));
    let facts = FactBus::new(live.clone());
    assert_eq!(
        facts.publish(&crate::session_events::tests::notice()).await,
        Err("not_a_routing_fact")
    );
    assert!(live.connected.lock().await.is_none());
}

#[tokio::test]
async fn live_facts_and_late_reader_share_one_module_credential() {
    let _serial = SERIAL.lock().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut peers = peers_for(crate::MODULE_ID).await;
        let live = peers.live.clone();
        let publishing = tokio::spawn(async move {
            live.publish(&crate::session_events::tests::notice())
                .await
                .unwrap();
            let send = Notice::fact(
                "send_state.aft",
                "s:id:1".into(),
                r#"{"v":1,"session_ref":"s","send_id":"id","seq":1,"state":"pending"}"#.into(),
            );
            live.publish(&send).await.unwrap();
            let mut turn = crate::session_events::tests::notice();
            turn.event_name = "turn_ended".into();
            live.publish(&turn).await.unwrap();
            let mut step = crate::session_events::tests::notice();
            step.event_name = crate::session_events::STEP_FINISHED.into();
            step.body = "{\"step\":1}".into();
            live.publish(&step).await.unwrap();
            FactBus::new(live)
                .publish(&Notice::fact(
                    "route_fact",
                    "route-1".into(),
                    "{\"op\":\"route.report\"}".into(),
                ))
                .await
                .unwrap();
        });
        for (suffix, expected) in [
            ("event.thalamus-harness.idle.v1", ""),
            (
                "event.thalamus-harness.send_state.v1.aft",
                r#"{"v":1,"session_ref":"s","send_id":"id","seq":1,"state":"pending"}"#,
            ),
            ("event.thalamus-harness.turn_ended.v1", ""),
            ("live.thalamus-harness.turn_ended.v1", ""),
            ("live.thalamus-harness.step.finished.v1", "{\"step\":1}"),
            (
                "event.thalamus-harness.route_fact.v1",
                "{\"op\":\"route.report\"}",
            ),
        ] {
            let packet = peers.received.recv().await.unwrap();
            assert_eq!(packet.subject, format!("ck.acct1.{suffix}"));
            assert_eq!(packet.body, expected.as_bytes());
            if suffix.contains("turn_ended") {
                assert!(packet.headers.iter().any(|(key, _)| key == "Nats-Msg-Id"));
            }
            let _ = packet.ack.send(());
        }
        publishing.await.unwrap();
        *peers.late.lock().unwrap() = Some(peer::Record {
            subject: "ck.acct1.event.aft.late_result_ready.v1.thalamus-harness".into(),
            headers: vec![("Nats-Msg-Id".into(), "late-1:thalamus-harness".into())],
            body: crate::native_tools::late_events::tests::AFT_BODY.to_vec(),
        });
        read_aft_hint(&mut peers).await;
        assert_eq!(
            peers.issued.load(Ordering::SeqCst),
            1,
            "bus users issued competing module credentials"
        );
        assert_eq!(
            peers.connections.load(Ordering::SeqCst),
            1,
            "bus users did not share the SDK connection"
        );
    })
    .await
    .expect("the shared bus proof did not finish");
}

async fn read_aft_hint(peers: &mut Peers) {
    use crate::native_tools::late_events::{sdk::SdkBus, Bus as _};
    let reader = SdkBus::new(peers.live.clone());
    let delivery = reader.next_late_result().await.unwrap().unwrap();
    assert_eq!(
        delivery.body,
        crate::native_tools::late_events::tests::AFT_BODY
    );
    crate::native_tools::late_events::tests::assert_aft_hint(&delivery.subject, &delivery.body);
    let acking = tokio::spawn(async move {
        delivery.receipt.ack().await.unwrap();
    });
    let ack = peers.received.recv().await.unwrap();
    assert!(ack.subject.starts_with("$JS.ACK."));
    assert_eq!(ack.body, b"+ACK");
    acking.await.unwrap();
}

#[tokio::test]
async fn sdk_published_aft_hint_reaches_the_late_decoder_as_raw_inline_bytes() {
    let _serial = SERIAL.lock().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut peers = peers_for(crate::MODULE_ID).await;
        let aft = BusClient::connect(
            peers.live.consumer().await.unwrap(),
            BusClientOptions::new("aft").unwrap(),
        )
        .await
        .unwrap();
        let publishing = tokio::spawn(async move {
            let _ack = aft
                .publish_event(
                    "late_result_ready",
                    1,
                    Some("thalamus-harness"),
                    "late-1:thalamus-harness",
                    crate::native_tools::late_events::tests::AFT_BODY,
                )
                .await
                .unwrap();
            aft
        });
        let packet = peers.received.recv().await.unwrap();
        assert_eq!(
            packet.subject,
            "ck.acct1.event.aft.late_result_ready.v1.thalamus-harness"
        );
        assert_eq!(
            packet.body,
            crate::native_tools::late_events::tests::AFT_BODY
        );
        packet.ack.send(()).unwrap();
        let _aft = publishing.await.unwrap();
        read_aft_hint(&mut peers).await;
    })
    .await
    .expect("the SDK inline hint roundtrip did not finish");
}
