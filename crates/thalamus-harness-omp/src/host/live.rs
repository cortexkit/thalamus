use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Provider(tokio::task::JoinHandle<()>);
impl Drop for Provider {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) async fn run() {
    let scratch = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    assert_ne!(port, 9999);
    let (requests, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let _provider = Provider(tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let (header_end, length) = loop {
                let mut buffer = [0u8; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&buffer[..count]);
                assert!(bytes.len() < 2 * rpc::MAX_FRAME_BYTES);
                if let Some(index) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&bytes[..index]);
                    assert!(headers.starts_with("POST /v1/chat/completions "));
                    let length: usize = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().unwrap())
                        })
                        .expect("content-length");
                    break (index + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let mut buffer = [0u8; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&buffer[..count]);
                assert!(bytes.len() < 2 * rpc::MAX_FRAME_BYTES);
            }
            let body: serde_json::Value =
                serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
            assert!(body["tools"].is_null() || body["tools"].as_array().is_some_and(Vec::is_empty));
            let hold = body.to_string().contains("HOLD_PROVIDER");
            requests.send(body).unwrap();
            if hold {
                let mut buffer = [0u8; 1024];
                while stream.read(&mut buffer).await.unwrap_or(0) != 0 {}
                continue;
            }
            let sse = concat!(
                "data: {\"id\":\"chatcmpl-private\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"PRIVATE_OMP_DONE\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"chatcmpl-private\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}", sse.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    }));
    let mut host = OmpHost::start(HostConfig {
        bun: std::env::var_os("THALAMUS_BUN_BIN")
            .expect("THALAMUS_BUN_BIN must name pinned Bun 1.4.2")
            .into(),
        omp_cli: std::env::var_os("THALAMUS_OMP_BIN")
            .expect("THALAMUS_OMP_BIN must name private OMP 18.11.1 dist/cli.js")
            .into(),
        root: scratch.path().join("launch"),
        model_base_url: format!("http://127.0.0.1:{port}/v1"),
    })
    .await
    .unwrap();
    let process = host.process_identity().clone();
    let omp_process = host.omp_process_identity().clone();
    assert!(observed.try_recv().is_err(), "startup sent a model request");
    assert_eq!(host.private.home, host.private.root.join("home"));
    host.call(RpcCommand::Prompt {
        message: "PRIVATE_OMP_PROMPT".into(),
        behavior: rpc::StreamingBehavior::Steer,
    })
    .await
    .unwrap();
    let request = tokio::time::timeout(Duration::from_secs(15), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(request.to_string().contains("PRIVATE_OMP_PROMPT"));
    let mut answered = false;
    loop {
        match host.next_event().await.unwrap() {
            Frame::MessageEnd { message } if message["role"] == "assistant" => {
                answered |= message["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|part| part["text"] == "PRIVATE_OMP_DONE");
            }
            Frame::PromptResult(result) => {
                assert_eq!(result.status, rpc::PromptStatus::Completed);
                break;
            }
            _ => {}
        }
    }
    assert!(answered);
    host.call(RpcCommand::Prompt {
        message: "HOLD_PROVIDER".into(),
        behavior: rpc::StreamingBehavior::Steer,
    })
    .await
    .unwrap();
    let held = tokio::time::timeout(Duration::from_secs(15), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(held.to_string().contains("HOLD_PROVIDER"));
    host.call(RpcCommand::Prompt {
        message: "RESTORE_FOLLOW".into(),
        behavior: rpc::StreamingBehavior::FollowUp,
    })
    .await
    .unwrap();
    let Reply::Interrupted(queue) = host.call(RpcCommand::Interrupt).await.unwrap() else {
        panic!("combined interrupt")
    };
    assert_eq!(queue.follow_up[0].text, "RESTORE_FOLLOW");
    loop {
        if let Frame::PromptResult(result) = host.next_event().await.unwrap() {
            if result.status == rpc::PromptStatus::Aborted {
                break;
            }
        }
    }
    let Reply::State(state) = host.call(RpcCommand::GetState).await.unwrap() else {
        panic!("state")
    };
    assert!(state.quiescent());
    assert!(
        observed.try_recv().is_err(),
        "restored queue woke a model request"
    );
    host.stop().unwrap();
    assert!(
        thalamus_harness::process_identity::read_identity(omp_process.pid)
            .unwrap()
            .is_none()
    );
    assert!(
        thalamus_harness::process_identity::read_identity(process.pid)
            .unwrap()
            .is_none()
    );
}
