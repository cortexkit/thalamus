use super::*;
use std::collections::BTreeMap;
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, connection_file, read_frame, write_frame, ConnectionInfo, Endpoint,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

struct Packet {
    subject: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    ack: tokio::sync::oneshot::Sender<()>,
}

// Only the transport peers are fake: FactBus and the SDK build the publication.
async fn peers() -> (
    FactBus,
    tokio::sync::mpsc::Receiver<Packet>,
    tempfile::TempDir,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let (sent, received) = tokio::sync::mpsc::channel(4);
    let nats = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        write.write_all(b"INFO {\"server_id\":\"wire-proof\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"auth_required\":true,\"nonce\":\"test-nonce\"}\r\n").await.unwrap();
        let mut read = BufReader::new(read);
        let mut subscriptions = BTreeMap::new();
        loop {
            let mut line = String::new();
            if read.read_line(&mut line).await.unwrap() == 0 {
                break;
            }
            let words: Vec<_> = line.split_whitespace().collect();
            match words.first().copied() {
                Some("CONNECT" | "UNSUB" | "PONG") => {}
                Some("PING") => write.write_all(b"PONG\r\n").await.unwrap(),
                Some("SUB") => {
                    subscriptions.insert(words[1].to_owned(), words.last().unwrap().to_string());
                }
                Some("HPUB") => {
                    assert_eq!(
                        words.len(),
                        5,
                        "the durable publication has no ack reply subject"
                    );
                    let header_bytes: usize = words[3].parse().unwrap();
                    let total: usize = words[4].parse().unwrap();
                    let mut bytes = vec![0; total + 2];
                    read.read_exact(&mut bytes).await.unwrap();
                    assert_eq!(&bytes[total..], b"\r\n");
                    let header_text = std::str::from_utf8(&bytes[..header_bytes]).unwrap();
                    let mut lines = header_text.split("\r\n");
                    assert_eq!(lines.next(), Some("NATS/1.0"));
                    let mut headers: Vec<_> = lines
                        .filter(|line| !line.is_empty())
                        .map(|line| {
                            let (key, value) = line.split_once(": ").unwrap();
                            (key.to_owned(), value.to_owned())
                        })
                        .collect();
                    headers.sort();
                    let (ack, allowed) = tokio::sync::oneshot::channel();
                    sent.send(Packet {
                        subject: words[1].to_owned(),
                        headers,
                        body: bytes[header_bytes..total].to_vec(),
                        ack,
                    })
                    .await
                    .unwrap();
                    allowed.await.unwrap();
                    let sid = subscriptions
                        .iter()
                        .find_map(|(subject, sid)| {
                            words[2]
                                .starts_with(subject.trim_end_matches(['*', '>']))
                                .then_some(sid)
                        })
                        .expect("a JetStream ack inbox subscription");
                    let ack = br#"{"stream":"EVENTS","seq":1}"#;
                    write
                        .write_all(format!("MSG {} {} {}\r\n", words[2], sid, ack.len()).as_bytes())
                        .await
                        .unwrap();
                    write.write_all(ack).await.unwrap();
                    write.write_all(b"\r\n").await.unwrap();
                }
                other => panic!("unexpected NATS command {other:?}: {line}"),
            }
        }
    });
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
            Duration::from_secs(2),
        )
        .await
        .unwrap();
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
                        json!({"op":"route.open","route_channel":7,"route_epoch":1})
                    }
                    other => panic!("unexpected control request {other}"),
                }
            } else {
                match body["method"].as_str().unwrap() {
                    "ckbus.credential" => {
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
    let live = Arc::new(LiveBus {
        factory: Arc::new(Fake::default()),
        credentials: Mutex::new(Some(Arc::new(Credentials {
            consumer,
            module_id: crate::MODULE_ID,
        }))),
        connected: Mutex::new(None),
        module_id: crate::MODULE_ID,
    });
    (FactBus::new(live), received, root, vec![nats, daemon])
}

/// Capture real SDK envelopes, including every header, and hold each publish ack.
#[tokio::test]
async fn sdk_route_facts_preserve_observation_report_and_pinned_sample_envelopes() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (facts, mut received, _root, tasks) = peers().await;
        let store = crate::routing::tests::scratch_store("sdk-route-facts");
        let publisher = crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT).unwrap();
        let observation = br#"{"op":"route.account_observe","params":{"admission_id":"admission-1","attempt_outcome":{"status":"served"},"credential_id":"credential-1","event_id":"observation-1","headers":{"anthropic-ratelimit-unified-5h-reset":"1794801910","anthropic-ratelimit-unified-5h-utilization":"0.42","anthropic-ratelimit-unified-7d-reset":"1794888310","anthropic-ratelimit-unified-7d-utilization":"0.18"},"kind":"attempt","run_id":"run-1","served_account_id":"account-1"}}"#;
        let report = br#"{"op":"route.report","params":{"decision_id":"decision-1","delivery_key":"delivery-1","outcome":"served"}}"#;
        let sample = include_bytes!("../../../../test-vectors/bus-route-fact-v1/typed-success.json");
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
            let packet = received.recv().await.unwrap();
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
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
    }).await.expect("the SDK route-fact publication did not finish");
}

#[tokio::test]
async fn sdk_fact_bus_refuses_other_event_kinds_before_connecting() {
    let fake = Fake::default();
    let facts = FactBus::new(Arc::new(bus(&fake)));
    assert_eq!(
        facts.publish(&crate::session_events::tests::notice()).await,
        Err("not_a_routing_fact")
    );
    assert_eq!(fake.0.initialized.load(Ordering::Relaxed), 0);
}
