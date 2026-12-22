use super::*;
use crate::runner::host::Host;
use crate::RunnerAssembly;
use thalamus_harness::contract::{DeliveryId, DeliveryOrigin};
use thalamus_harness::ledger::DeliveryCaller;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) struct Server {
    pub client: Arc<Client>,
    pub asked: Arc<Mutex<Vec<String>>>,
    pub endpoint: ServerEndpoint,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn server(answers: Vec<(u16, Value)>) -> Server {
    server_mode(answers, false, false).await
}

async fn server_mode(answers: Vec<(u16, Value)>, held: bool, forwarded: bool) -> Server {
    let count = answers.len();
    let mut answers = answers.into_iter();
    server_replying(count, held, forwarded, move |_| answers.next().unwrap()).await
}

pub(super) async fn server_replying(
    count: usize,
    held: bool,
    forwarded: bool,
    mut answer: impl FnMut(&str) -> (u16, Value) + Send + 'static,
) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let endpoint = ServerEndpoint {
        base_url: base_url.clone(),
        password: "unused".into(),
    };
    let client = Arc::new(if held {
        Client::through_holder(thalamus_harness_opencode::http::HolderEndpoint {
            base_url,
            token: "unused".into(),
            generation: Some(1),
        })
        .unwrap()
    } else {
        Client::new(endpoint.clone()).unwrap()
    });
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let task = tokio::spawn(async move {
        for _ in 0..count {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut chunk = [0; 1024];
                let read = stream.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
                if let Some(at) = request.windows(4).position(|s| s == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..at]);
                    let length: usize = head
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= at + 4 + length {
                        break;
                    }
                }
            }
            let line = String::from_utf8_lossy(&request)
                .lines()
                .next()
                .unwrap()
                .to_owned();
            let (status, body) = answer(&line);
            seen.lock().unwrap().push(line);
            if status == 0 {
                continue;
            }
            let body = if body.is_null() {
                String::new()
            } else {
                body.to_string()
            };
            let marker =
                if forwarded && request.starts_with(b"POST /api/session/ses_prompt/prompt ") {
                    "x-thalamus-prompt-answered: true\r\n"
                } else {
                    ""
                };
            stream.write_all(format!("HTTP/1.1 {status} X\r\n{marker}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    });
    Server {
        client,
        asked,
        endpoint,
        task,
    }
}

pub(super) fn host(root: &std::path::Path, loader: bool) -> Opencode2Host {
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("not-executed"),
            plugin: root.to_owned(),
            loader: loader.then(|| root.to_owned()),
            providers: json!({}),
            hosts: Default::default(),
        },
        root,
    );
    host.attached.lock().unwrap().insert(
        "head".into(),
        Attached {
            session: SessionId("ses_prompt".into()),
            reference: "head".into(),
            directory: "/project".into(),
        },
    );
    host
}

pub(super) fn request() -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId("prompt-error".into()),
        session: SessionId("ses_prompt".into()),
        class: DeliveryClass::Queue,
        origin: DeliveryOrigin::Person,
        text: "do not run late".into(),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}

async fn deliver(host: &Opencode2Host, client: Arc<Client>) -> Receipt {
    host.seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .ok()
        .unwrap();
    host.deliver("head", request()).await.unwrap()
}

async fn send_rig(
    root: &std::path::Path,
    providers: Value,
) -> (Server, Arc<crate::runner::Runner>, crate::runner::Binding) {
    let server = server_replying(12, false, false, |line| {
        if line == "POST /api/session HTTP/1.1" || line.ends_with("/prompt HTTP/1.1") {
            (200, json!({"data":{}}))
        } else {
            (404, Value::Null)
        }
    })
    .await;
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger.clone(),
        serde_json::from_value(json!({
            "executable":root.join("not-executed"), "plugin":root, "providers":providers,
        }))
        .unwrap(),
        root,
    ));
    let client = server.client.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .is_ok());
    host.set_secrets(crate::module_secrets::Secrets::stand_in());
    host.start_server().await.unwrap();
    let host: Arc<dyn Host> = host;
    let runner = crate::runner::Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        std::collections::BTreeMap::from([(HARNESS.into(), host)]),
        None,
    )
    .unwrap();
    let mut binding = crate::runner::stand_in::owner();
    binding.set_folder(root.to_str().unwrap());
    (server, runner, binding)
}

const FIRST_SEND: &[u8] =
    br#"{"method":"session.send","params":{"send_id":"first","prompt":"Hello"}}"#;

#[tokio::test]
async fn opencode2_send_refuses_a_modelless_first_prompt_without_contacting_the_server() {
    let root = tempfile::tempdir().unwrap();
    let (server, runner, binding) = send_rig(root.path(), json!({})).await;
    let answer = runner.dispatch(&binding, FIRST_SEND).await;
    let asked = server.asked.lock().unwrap();
    assert!(
        asked.is_empty(),
        "the refused send reached OpenCode: {asked:?}; reply: {answer:?}"
    );
    let refusal = answer.unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail, Some(json!({"field":"model"})));
    assert!(runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());

    // Error frames serialize the refusal as a JSON value, with no reply wrapper.
    let body = serde_json::to_vec(&serde_json::to_value(refusal).unwrap()).unwrap();
    let sample = "reply.json";
    if let Some(dir) = std::env::var_os("THALAMUS_MODEL_REQUIRED_VECTORS") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(sample), body).unwrap();
    } else {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/model-required-v1");
        assert_eq!(std::fs::read(dir.join(sample)).unwrap(), body);
    }
}

#[tokio::test]
async fn opencode2_send_accepts_the_deployment_model() {
    let root = tempfile::tempdir().unwrap();
    let (server, runner, binding) = send_rig(root.path(), json!({"model":"probe/probe"})).await;
    let reply = runner.dispatch(&binding, FIRST_SEND).await.unwrap();
    assert!(
        serde_json::from_str::<Value>(&reply).unwrap()["run_id"].is_string(),
        "{reply}"
    );
    assert!(server
        .asked
        .lock()
        .unwrap()
        .iter()
        .any(|line| line == "POST /api/session HTTP/1.1"));
}

#[tokio::test]
async fn an_answered_prompt_error_with_no_stored_message_is_not_sent_with_proof() {
    assert_answered_500_is_not_sent(Value::Null).await;
}

#[tokio::test]
async fn an_answered_unknown_error_500_is_not_sent_with_proof() {
    assert_answered_500_is_not_sent(json!({
        "_tag": "UnknownError",
        "message": "Server failed to handle the request. Check server logs for details.",
        "ref": "err_0123abcd",
    }))
    .await;
}

async fn assert_answered_500_is_not_sent(body: Value) {
    for parked in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let host = host(root.path(), false);
        let message = "msg_chosen";
        host.ledger
            .lock()
            .unwrap()
            .accept(
                DeliveryRequest {
                    delivery_id: DeliveryId("prompt-error".into()),
                    session: SessionId("ses_prompt".into()),
                    class: DeliveryClass::Queue,
                    origin: DeliveryOrigin::Person,
                    text: "do not run late".into(),
                    text_sha256: None,
                    template: None,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                    model: None,
                },
                crate::now(),
            )
            .unwrap();
        host.ledger
            .lock()
            .unwrap()
            .bind_host_metadata(
                &DeliveryId("prompt-error".into()),
                HostDeliveryMetadata {
                    encoding: MESSAGE_ENCODING.into(),
                    message_id: MessageId(message.into()),
                    part_id: String::new(),
                },
            )
            .unwrap();
        let mut answers = vec![
            (500, body.clone()),
            (404, Value::Null),
            (
                200,
                json!({"data": if parked { json!([{"id":message}]) } else { json!([]) }}),
            ),
        ];
        if parked {
            answers.push((204, Value::Null));
        }
        answers.push((404, Value::Null));
        let server = server_mode(answers, true, true).await;
        let receipt = deliver(&host, server.client.clone()).await;
        assert!(
            matches!(receipt.state, ReceiptState::NotSent { .. }),
            "{:?}",
            receipt.state
        );
        assert_eq!(
            receipt.not_forwarded.unwrap().cause,
            thalamus_harness::ledger::not_forwarded_causes::NOT_FORWARDED
        );
        let mut expected = vec![
            "POST /api/session/ses_prompt/prompt HTTP/1.1",
            "GET /api/session/ses_prompt/message/msg_chosen HTTP/1.1",
            "GET /api/session/ses_prompt/inbox HTTP/1.1",
        ];
        if parked {
            expected.push("DELETE /api/session/ses_prompt/inbox/msg_chosen HTTP/1.1");
        }
        expected.push("GET /api/session/ses_prompt/message/msg_chosen HTTP/1.1");
        assert_eq!(*server.asked.lock().unwrap(), expected);
    }
}

#[tokio::test]
async fn an_unproven_prompt_error_keeps_its_unknown_outcome() {
    let absent = (404, Value::Null);
    let stored = (200, json!({"data":{"id":"stored", "type":"user"}}));
    let empty = (200, json!({"data":[]}));
    let failed = (500, Value::Null);
    for answers in [
        vec![failed.clone(), stored.clone()],
        vec![failed.clone(), failed.clone()],
        vec![failed.clone(), absent.clone(), absent.clone()],
        vec![failed.clone(), absent.clone(), empty.clone(), stored],
        vec![failed.clone(), absent.clone(), empty, failed.clone()],
        vec![(0, Value::Null)],
    ] {
        let root = tempfile::tempdir().unwrap();
        let host = host(root.path(), false);
        let expected = answers.len();
        let server = server(answers).await;
        let receipt = deliver(&host, server.client.clone()).await;
        assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
        assert!(receipt.not_forwarded.is_none());
        assert_eq!(server.asked.lock().unwrap().len(), expected);
    }
}

#[tokio::test]
async fn a_full_holder_is_proof_that_it_never_forwarded_the_prompt() {
    for code in ["request_budget", "connection_limit"] {
        let root = tempfile::tempdir().unwrap();
        let host = host(root.path(), false);
        let server = server_mode(vec![(503, json!({"error": code}))], true, false).await;
        let receipt = deliver(&host, server.client.clone()).await;
        assert!(
            matches!(receipt.state, ReceiptState::NotSent { .. }),
            "{code}: {receipt:?}"
        );
        assert_eq!(
            receipt.not_forwarded.unwrap().cause,
            thalamus_harness::ledger::not_forwarded_causes::HOLDER_FULL,
            "{code}"
        );
    }
}

#[tokio::test]
async fn a_holder_made_502_keeps_the_prompt_unknown_without_running_the_proof() {
    let root = tempfile::tempdir().unwrap();
    let host = host(root.path(), false);
    let server = server_mode(vec![(502, json!({"error":"outcome_unknown"}))], true, false).await;
    let receipt = deliver(&host, server.client.clone()).await;
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
    assert!(receipt.not_forwarded.is_none());
    assert_eq!(
        *server.asked.lock().unwrap(),
        ["POST /api/session/ses_prompt/prompt HTTP/1.1"]
    );
}

#[tokio::test]
async fn inbox_withdrawal_cannot_prove_absence_if_the_prompt_landed() {
    let root = tempfile::tempdir().unwrap();
    let host = host(root.path(), false);
    let message = "msg_raced";
    let server = inbox_prompt_taken_on_wake(message).await;
    let client = server.client.clone();
    host.seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .ok()
        .unwrap();
    let result = host
        .withdraw_unstored("head", &SessionId("ses_prompt".into()), message)
        .await;
    assert!(result.is_err(), "a landed prompt was reported unsent");
    assert_eq!(
        server.asked.lock().unwrap().last().unwrap(),
        "GET /api/session/ses_prompt/message/msg_raced HTTP/1.1"
    );
}

#[tokio::test]
async fn failed_run_cannot_refuse_a_prompt_that_landed_during_inbox_withdrawal() {
    let root = tempfile::tempdir().unwrap();
    let host = host(root.path(), false);
    let message = "msg_raced";
    let server = inbox_prompt_taken_on_wake(message).await;
    let client = server.client.clone();
    host.seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .ok()
        .unwrap();
    let result = host
        .refused_delivery("head", &SessionId("ses_prompt".into()), message, 1)
        .await;
    assert!(result.is_none(), "a landed prompt was refused: {result:?}");
    assert_eq!(
        server.asked.lock().unwrap().last().unwrap(),
        "GET /api/session/ses_prompt/message/msg_raced HTTP/1.1"
    );
}

async fn inbox_prompt_taken_on_wake(message: &'static str) -> Server {
    let mut landed = false;
    server_replying(8, false, false, move |line| {
        let request = line.strip_suffix(" HTTP/1.1").unwrap();
        let request = request.replace("/api/session/ses_prompt", "");
        if request == "GET /inbox" {
            assert!(!landed);
            (200, json!({"data":[{"id":message}]}))
        } else if request.starts_with("GET /message?") {
            (
                200,
                json!({"data":[{"id":"msg_idle", "type":"idle", "outcome":"failed",
                "time":{"created":2}, "error":{"type":"unknown", "message":"old failure"}}]}),
            )
        } else if request == format!("DELETE /inbox/{message}") {
            landed = true;
            (404, Value::Null)
        } else if request == format!("GET /message/{message}") {
            if landed {
                (200, json!({"data":{"id":message, "type":"user"}}))
            } else {
                (404, Value::Null)
            }
        } else {
            panic!("unexpected request: {line}");
        }
    })
    .await
}
