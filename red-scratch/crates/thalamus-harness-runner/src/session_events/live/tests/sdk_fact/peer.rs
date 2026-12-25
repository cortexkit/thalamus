use super::*;

#[derive(Clone)]
pub(super) struct Record {
    pub subject: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

pub(super) async fn nats(
    listener: tokio::net::TcpListener,
    sent: tokio::sync::mpsc::Sender<Packet>,
    late: Arc<StdMutex<Option<Record>>>,
    connections: Arc<AtomicUsize>,
) {
    let mut peers = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _) = accepted.unwrap();
                connections.fetch_add(1, Ordering::SeqCst);
                peers.spawn(serve(socket, sent.clone(), late.clone()));
            }
            result = peers.join_next(), if !peers.is_empty() => { result.unwrap().unwrap(); }
        }
    }
}

async fn message(
    write: &mut tokio::net::tcp::OwnedWriteHalf,
    subscriptions: &BTreeMap<String, String>,
    inbox: &str,
    body: &[u8],
) {
    let sid = subscriptions
        .iter()
        .find_map(|(subject, sid)| {
            inbox
                .starts_with(subject.trim_end_matches(['*', '>']))
                .then_some(sid)
        })
        .expect("a reply inbox subscription");
    write
        .write_all(format!("MSG {inbox} {sid} {}\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    write.write_all(body).await.unwrap();
    write.write_all(b"\r\n").await.unwrap();
}

async fn serve(
    socket: tokio::net::TcpStream,
    sent: tokio::sync::mpsc::Sender<Packet>,
    late: Arc<StdMutex<Option<Record>>>,
) {
    let (read, mut write) = socket.into_split();
    write.write_all(b"INFO {\"server_id\":\"wire-proof\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"auth_required\":true,\"nonce\":\"test-nonce\"}\r\n").await.unwrap();
    let mut read = BufReader::new(read);
    let mut subscriptions = BTreeMap::new();
    loop {
        let mut line = String::new();
        if read.read_line(&mut line).await.unwrap() == 0 {
            return;
        }
        let words: Vec<_> = line.split_whitespace().collect();
        match words.first().copied() {
            Some("CONNECT" | "UNSUB" | "PONG") => {}
            Some("PING") => write.write_all(b"PONG\r\n").await.unwrap(),
            Some("SUB") => {
                subscriptions.insert(words[1].to_owned(), words.last().unwrap().to_string());
            }
            Some("HPUB" | "PUB") => {
                let has_headers = words[0] == "HPUB";
                let has_reply = words.len() == if has_headers { 5 } else { 4 };
                let reply = has_reply.then(|| words[2]);
                let total: usize = words.last().unwrap().parse().unwrap();
                let header_bytes: usize = if has_headers {
                    words[words.len() - 2].parse().unwrap()
                } else {
                    0
                };
                let mut bytes = vec![0; total + 2];
                read.read_exact(&mut bytes).await.unwrap();
                assert_eq!(&bytes[total..], b"\r\n");
                let mut headers = Vec::new();
                if has_headers {
                    let text = std::str::from_utf8(&bytes[..header_bytes]).unwrap();
                    let mut lines = text.split("\r\n");
                    assert_eq!(lines.next(), Some("NATS/1.0"));
                    headers = lines
                        .filter(|line| !line.is_empty())
                        .map(|line| {
                            let (key, value) = line.split_once(": ").unwrap();
                            (key.to_owned(), value.to_owned())
                        })
                        .collect();
                    headers.sort();
                }
                let body = bytes[header_bytes..total].to_vec();
                let subject = words[1];
                if subject.starts_with("$JS.API.CONSUMER.INFO.") {
                    // The stream is the one the client asked about: the reader checks that a
                    // delivery's ack names its own stream and durable.
                    let stream = subject.split('.').nth(4).unwrap();
                    // The durable reports its filters as ck-bus creates them, one exact subject
                    // per provider in `filter_subjects`: the reader drops any delivery whose
                    // subject falls outside the filters the server names.
                    let reply_body = serde_json::to_vec(&json!({
                        "stream_name":stream, "name":crate::native_tools::late_events::DURABLE,
                        "created":"2026-01-01T00:00:00Z", "config":{"durable_name":crate::native_tools::late_events::DURABLE,"ack_policy":"explicit","deliver_policy":"all","filter_subjects":["ck.acct1.event.aft.late_result_ready.v1.thalamus-harness","ck.acct1.event.cerebellum.late_result_ready.v1.thalamus-harness","ck.acct1.event.basal.late_result_ready.v1.thalamus-harness","ck.acct1.event.prefrontal.late_result_ready.v1.thalamus-harness"]},
                        "delivered":{"consumer_seq":0,"stream_seq":0}, "ack_floor":{"consumer_seq":0,"stream_seq":0},
                        "num_ack_pending":0,"num_redelivered":0,"num_waiting":0,"num_pending":1
                    })).unwrap();
                    message(&mut write, &subscriptions, reply.unwrap(), &reply_body).await;
                } else if subject.starts_with("$JS.API.CONSUMER.MSG.NEXT.") {
                    let record = late.lock().unwrap().take().expect("no queued late result");
                    let inbox = reply.unwrap();
                    let sid = subscriptions.get(inbox).expect("pull inbox");
                    let mut header = String::from("NATS/1.0\r\n");
                    for (key, value) in record.headers {
                        header.push_str(&format!("{key}: {value}\r\n"));
                    }
                    header.push_str("\r\n");
                    let total = header.len() + record.body.len();
                    let ack = format!(
                        "$JS.ACK.{}.{}.1.1.1.1.0",
                        subject.split('.').nth(5).unwrap(),
                        crate::native_tools::late_events::DURABLE
                    );
                    write
                        .write_all(
                            format!(
                                "HMSG {} {sid} {ack} {} {total}\r\n",
                                record.subject,
                                header.len()
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                    write.write_all(header.as_bytes()).await.unwrap();
                    write.write_all(&record.body).await.unwrap();
                    write.write_all(b"\r\n").await.unwrap();
                } else if subject.starts_with("$JS.ACK.") {
                    let (ack, _) = tokio::sync::oneshot::channel();
                    sent.send(Packet {
                        subject: subject.into(),
                        headers,
                        body,
                        ack,
                    })
                    .await
                    .unwrap();
                    message(&mut write, &subscriptions, reply.unwrap(), b"").await;
                } else {
                    if subject.contains(".late_result_ready.") {
                        *late.lock().unwrap() = Some(Record {
                            subject: subject.into(),
                            headers: headers.clone(),
                            body: body.clone(),
                        });
                    }
                    let (ack, allowed) = tokio::sync::oneshot::channel();
                    sent.send(Packet {
                        subject: subject.into(),
                        headers,
                        body,
                        ack,
                    })
                    .await
                    .unwrap();
                    if let Some(reply) = reply {
                        allowed.await.unwrap();
                        message(
                            &mut write,
                            &subscriptions,
                            reply,
                            br#"{"stream":"EVENTS","seq":1}"#,
                        )
                        .await;
                    }
                }
            }
            other => panic!("unexpected NATS command {other:?}: {line}"),
        }
    }
}
