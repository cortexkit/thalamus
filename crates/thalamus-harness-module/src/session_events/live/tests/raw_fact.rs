use super::*;
use std::collections::BTreeMap;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

/// Run the real FactBus -> LiveBus -> NatsConnection publisher against a small
/// NATS peer. Capturing the socket bytes, rather than calling the wire helper,
/// catches a production publisher that drops a header or switches to an empty body.
#[tokio::test]
async fn production_fact_bus_keeps_body_id_digest_and_waits_for_the_publish_ack() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("nats://{}", listener.local_addr().unwrap());
        let (packet, received) = tokio::sync::oneshot::channel();
        let (allow_ack, acknowledged) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (read, mut write) = socket.into_split();
            write.write_all(b"INFO {\"server_id\":\"wire-proof\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true}\r\n").await.unwrap();
            let mut read = BufReader::new(read);
            let mut subscription = None;
            let mut packet = Some(packet);
            let mut acknowledged = Some(acknowledged);
            loop {
                let mut line = String::new();
                if read.read_line(&mut line).await.unwrap() == 0 { break; }
                let words: Vec<_> = line.split_whitespace().collect();
                match words.first().copied() {
                    Some("CONNECT" | "UNSUB" | "PONG") => {}
                    Some("PING") => write.write_all(b"PONG\r\n").await.unwrap(),
                    Some("SUB") => subscription = Some(words.last().unwrap().to_string()),
                    Some("HPUB") => {
                        assert_eq!(words.len(), 5, "the durable publication has no ack reply subject");
                        let header_bytes: usize = words[3].parse().unwrap();
                        let total: usize = words[4].parse().unwrap();
                        let mut bytes = vec![0; total + 2];
                        read.read_exact(&mut bytes).await.unwrap();
                        assert_eq!(&bytes[total..], b"\r\n");
                        packet.take().unwrap().send((words[1].to_owned(),
                            bytes[..header_bytes].to_vec(), bytes[header_bytes..total].to_vec())).unwrap();
                        acknowledged.take().unwrap().await.unwrap();
                        let ack = br#"{"stream":"EVENTS","seq":1}"#;
                        write.write_all(format!("MSG {} {} {}\r\n", words[2], subscription.as_ref().unwrap(), ack.len()).as_bytes()).await.unwrap();
                        write.write_all(ack).await.unwrap();
                        write.write_all(b"\r\n").await.unwrap();
                    }
                    other => panic!("unexpected NATS command {other:?}: {line}"),
                }
            }
        });
        let connection = NatsConnection::connect(address.as_str(),
            async_nats::ConnectOptions::new().max_reconnects(0),
            ConnectConfig::new("wire-proof").unwrap()).await.unwrap();
        let fake = Fake::default();
        let credential: Credential = serde_json::from_value(fake.call("ckbus.credential", json!({})).await.unwrap()).unwrap();
        let live = Arc::new(LiveBus {
            factory: Arc::new(fake), credentials: Mutex::new(None),
            connected: Mutex::new(Some(Connected { credential, connection: Arc::new(connection) })),
            module_id: crate::MODULE_ID,
        });
        let facts = FactBus::new(live);
        let publishing = tokio::spawn(async move {
            facts.publish(&Notice::fact(super::super::super::ROUTE_FACT,
                "event-1".into(), r#"{"count":1}"#.into())).await
        });
        let (subject, headers, body) = received.await.unwrap();
        assert_eq!(subject, "ck.credential_account.event.thalamus-harness.route_fact.v1");
        assert_eq!(body, br#"{"count":1}"#);
        let headers = String::from_utf8(headers).unwrap();
        let mut lines = headers.split("\r\n");
        assert_eq!(lines.next(), Some("NATS/1.0"));
        let headers: BTreeMap<_, _> = lines.filter(|line| !line.is_empty())
            .map(|line| line.split_once(": ").unwrap()).collect();
        assert_eq!(headers, BTreeMap::from([
            ("Nats-Msg-Id", "event-1"),
            ("Ck-Content-Digest", "6aea6dfe6561984cdc5c54ead84d47d2cf29e48253ae282aef237404adad4661"),
        ]));
        assert!(!publishing.is_finished(), "an unacknowledged fact was reported published");
        allow_ack.send(()).unwrap();
        publishing.await.unwrap().unwrap();
        server.abort();
        let _ = server.await;
    }).await.expect("the production fact publication did not finish");
}
