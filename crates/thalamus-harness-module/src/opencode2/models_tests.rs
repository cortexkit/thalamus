use super::*;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

/// OpenCode 2.3.0 gives up on a location's first model-list request while that location's
/// plugins are loading, and answers the next one. A first failed read is tried once more,
/// so a send naming a model isn't refused as if the host couldn't say which models it has.
#[tokio::test]
async fn a_model_list_that_fails_once_is_read_on_the_second_try() {
    let root = crate::tests::scratch::scratch("models-second-try");
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            providers: json!({}),
            hosts: Default::default(),
            loader: None,
        },
        &root,
    ));
    // A server whose first model-list answer is an error and whose second is the list.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let reply = if counted.fetch_add(1, SeqCst) == 0 {
                "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .to_owned()
            } else {
                let body = r#"{"data":[{"providerID":"anthropic","id":"claude-test","limit":{"context":200000,"output":32000}}]}"#;
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            let _ = stream.write_all(reply.as_bytes());
        }
    });
    let _ = host.seams.launch.set(Box::new(move || {
        Ok(Arc::new(
            Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: format!("http://{address}/"),
                password: "unused".into(),
            })
            .unwrap(),
        ))
    }));
    let model = crate::management::OpenModel {
        id: "claude-test".into(),
        provider: "anthropic".into(),
    };
    let route = crate::runner::host::Host::model_route(&*host, &model, "/work")
        .await
        .expect("the list was read on the second try");
    assert_eq!(route.as_deref(), Some("anthropic.messages"));
    assert_eq!(asked.load(SeqCst), 2);
}
