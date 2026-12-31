//! OpenCode 2's background server. It runs on when the last window is closed, so a person who
//! is asked to close OpenCode can have nothing left to close. OpenCode has a command that ends
//! it and one that starts it.
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};
use thalamus_harness_opencode::{http::ServerEndpoint, v2::Client};

// A test on a busy computer isn't about how fast the answer comes.
const ANSWER: Duration = Duration::from_secs(if cfg!(test) { 30 } else { 2 });
/// OpenCode keeps one file for each of its release channels.
const FILES: usize = 16;

/// What Setup needs to end such a server, and to start it again afterwards.
#[derive(Serialize)]
pub(super) struct Service {
    /// Whether an agent works in it now. `None` when it doesn't say.
    busy: Option<bool>,
    stop: [String; 3],
    start: [String; 3],
}

impl Service {
    pub(super) fn of(program: &Path, busy: Option<bool>) -> Self {
        let command = |what: &str| {
            let program = program.to_string_lossy().into_owned();
            [program, "service".to_owned(), what.to_owned()]
        };
        Self {
            busy,
            stop: command("stop"),
            start: command("start"),
        }
    }
}

/// How such a server names itself in OpenCode's state folder.
#[derive(Deserialize)]
struct Registration {
    pid: u32,
    url: String,
    #[serde(default)]
    password: String,
}

/// Which of the servers `pids` work now, as far as they say.
pub(super) async fn busy(state: &Path, pids: &BTreeSet<u32>) -> BTreeMap<u32, bool> {
    let mut found = BTreeMap::new();
    let Ok(files) = std::fs::read_dir(state) else {
        return found;
    };
    let named = files.flatten().filter(|file| {
        let name = file.file_name();
        let name = name.to_string_lossy();
        name.starts_with("service") && name.ends_with(".json")
    });
    for file in named.take(FILES) {
        let Some(registration) = std::fs::read(file.path())
            .ok()
            .and_then(|text| serde_json::from_slice::<Registration>(&text).ok())
            .filter(|registration| pids.contains(&registration.pid))
        else {
            continue;
        };
        let endpoint = ServerEndpoint {
            base_url: registration.url,
            password: registration.password,
        };
        let Ok(client) = Client::new(endpoint) else {
            continue;
        };
        if let Ok(Ok(active)) = tokio::time::timeout(ANSWER, client.any_active()).await {
            found.insert(registration.pid, active);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that answers which sessions are active, and hands over the request it got.
    async fn server(active: &'static str) -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let asked = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                let mut some = [0; 1024];
                let read = stream.read(&mut some).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&some[..read]);
            }
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{active}",
                active.len()
            );
            stream.write_all(answer.as_bytes()).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        (url, asked)
    }

    #[tokio::test]
    async fn a_background_server_says_whether_an_agent_works_in_it() {
        let state = tempfile::tempdir().unwrap();
        let (working, asked) = server(r#"{"data":{"ses_1":{"type":"running"}}}"#).await;
        let (resting, _) = server(r#"{"data":{}}"#).await;
        let write = |name: &str, body: serde_json::Value| {
            std::fs::write(state.path().join(name), body.to_string()).unwrap();
        };
        write(
            "service.json",
            serde_json::json!({"pid": 11, "url": working, "password": "secret"}),
        );
        write(
            "service-local.json",
            serde_json::json!({"pid": 12, "url": resting, "password": "another secret"}),
        );
        // One whose process is gone, one on another address, and a settings file.
        write(
            "service-old.json",
            serde_json::json!({"pid": 13, "url": "http://127.0.0.1:1"}),
        );
        write(
            "service-far.json",
            serde_json::json!({"pid": 14, "url": "http://192.0.2.1:4096"}),
        );
        write("service-config.json", serde_json::json!({"port": 1}));
        let busy = busy(state.path(), &[11, 12, 14].into()).await;
        assert_eq!(busy, [(11, true), (12, false)].into());
        let asked = asked.await.unwrap().to_ascii_lowercase();
        assert!(
            asked.starts_with("get /api/session/active ") && asked.contains("authorization: basic")
        );
    }

    #[test]
    fn the_commands_name_the_program_that_runs() {
        let service = Service::of(Path::new("/opt/opencode"), Some(false));
        assert_eq!(
            serde_json::to_value(service).unwrap(),
            serde_json::json!({
                "busy": false,
                "stop": ["/opt/opencode", "service", "stop"],
                "start": ["/opt/opencode", "service", "start"],
            })
        );
    }
}
