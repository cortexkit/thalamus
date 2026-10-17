use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
};

struct Fake {
    url: String,
    calls: Arc<AtomicUsize>,
    requests: mpsc::UnboundedReceiver<String>,
    task: JoinHandle<()>,
}

impl Fake {
    async fn new(response: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let (sender, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let count = socket.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..count]);
                    if let Some(end) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&bytes[..end]);
                        let length = header
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|n| n.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if bytes.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                counted.fetch_add(1, Ordering::SeqCst);
                sender.send(String::from_utf8(bytes).unwrap()).unwrap();
                socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}", response.len(), response).as_bytes()).await.unwrap();
            }
        });
        Self {
            url,
            calls,
            requests,
            task,
        }
    }
}
impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn using(f: &Fixture, fake: &Fake) -> Engine {
    let mut config = f.config.clone();
    config.server_url = fake.url.clone();
    Engine::open(f.store.clone(), Some(config))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn status_includes_descendant_and_uses_verbatim_directory() {
    let f = Fixture::new();
    session(&f.database(), "ses_child", Some("ses_root"), 2);
    let mut fake = Fake::new(r#"{"ses_child":{"type":"busy"}}"#).await;
    assert_eq!(
        using(&f, &fake).busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Busy,
            reason: None
        }
    );
    let request = fake.requests.recv().await.unwrap();
    assert!(request.starts_with("GET /session/status?directory=%2Fexact%2Fpath%2F..%2Frepo%20%26%20%3F%E9%9B%AA HTTP/1.1\r\n"), "{request}");
    let idle = Fake::new(r#"{"unrelated":{"type":"busy"}}"#).await;
    assert_eq!(
        using(&f, &idle).busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Idle,
            reason: None
        }
    );
}

#[tokio::test]
async fn reachable_empty_status_reports_open_turn_residue_without_blocking() {
    let f = Fixture::new();
    let db = f.database();
    session(&db, "ses_child", Some("ses_root"), 2);
    db.execute("INSERT INTO message VALUES ('msg_child_z','ses_child',10,10,'{\"role\":\"assistant\",\"time\":{\"created\":10}}')", []).unwrap();
    db.execute("INSERT INTO message VALUES ('msg_user','ses_child',30,30,'{\"role\":\"user\",\"time\":{\"created\":30}}')", []).unwrap();
    let fake = Fake::new("{}").await;
    let engine = using(&f, &fake);
    assert_eq!(
        engine.busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Idle,
            reason: Some("open_turn_residue")
        }
    );
    db.execute("INSERT INTO message VALUES ('msg_child_a','ses_child',20,20,'{\"role\":\"assistant\",\"time\":{\"created\":20,\"completed\":21}}')", []).unwrap();
    assert_eq!(
        engine.busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Idle,
            reason: None
        }
    );
    db.execute("UPDATE message SET data='{\"role\":\"assistant\",\"error\":{\"name\":\"abort\"},\"time\":{\"created\":20}}' WHERE id='msg_child_a'", []).unwrap();
    assert_eq!(
        engine.busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Idle,
            reason: None
        }
    );
}

async fn unreachable_engine(f: &Fixture) -> Engine {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = f.config.clone();
    config.server_url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    Engine::open(f.store.clone(), Some(config))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn unreachable_server_is_unknown_not_idle() {
    let f = Fixture::new();
    let engine = unreachable_engine(&f).await;
    assert_eq!(
        engine.busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Unknown,
            reason: None
        }
    );
    let invalid = Fake::new("not json").await;
    assert_eq!(
        using(&f, &invalid).busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Unknown,
            reason: None
        }
    );
}

#[tokio::test]
async fn unreachable_with_open_turn_is_busy() {
    let f = Fixture::new();
    let db = f.database();
    session(&db, "ses_child", Some("ses_root"), 2);
    db.execute("INSERT INTO message VALUES ('msg_child','ses_child',10,10,'{\"role\":\"assistant\",\"time\":{\"created\":10}}')", []).unwrap();
    assert_eq!(
        unreachable_engine(&f)
            .await
            .busy(&f.reference)
            .await
            .unwrap(),
        BusyResult {
            state: Busy::Busy,
            reason: None
        }
    );
}

#[tokio::test]
async fn assistant_finish_without_completed_time_counts_as_complete() {
    let f = Fixture::new();
    let db = f.database();
    db.execute("UPDATE message SET data='{\"role\":\"assistant\",\"time\":{\"created\":10},\"finish\":\"stop\"}' WHERE id='msg_z'", []).unwrap();
    let fake = Fake::new("{}").await;
    assert_eq!(
        using(&f, &fake).busy(&f.reference).await.unwrap(),
        BusyResult {
            state: Busy::Idle,
            reason: None
        }
    );
    assert_eq!(
        unreachable_engine(&f)
            .await
            .busy(&f.reference)
            .await
            .unwrap(),
        BusyResult {
            state: Busy::Unknown,
            reason: None
        }
    );
}

#[tokio::test]
async fn release_patches_once_and_tombstone_persists() {
    let f = Fixture::new();
    let prepared = f.export();
    f.engine.commit(&prepared.token).unwrap();
    let mut fake = Fake::new("{}").await;
    let engine = using(&f, &fake);
    let result = engine
        .release(&f.reference, "holder", &prepared.cut.cut_id, 1720000000123)
        .await
        .unwrap();
    assert_eq!(
        result,
        Release {
            enforced: false,
            archived: true
        }
    );
    let request = fake.requests.recv().await.unwrap();
    assert!(
        request.starts_with("PATCH /session/ses_root?directory="),
        "{request}"
    );
    let body: serde_json::Value =
        serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"time":{"archived":1720000000123u64}})
    );
    assert!(f
        .reopen()
        .released(&f.reference, "holder", &prepared.cut.cut_id)
        .unwrap());
    using(&f, &fake)
        .release(&f.reference, "holder", &prepared.cut.cut_id, 1720000000123)
        .await
        .unwrap();
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    let archive: Option<i64> = f
        .database()
        .query_row(
            "SELECT time_archived FROM session WHERE id='ses_root'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        archive, None,
        "only the fake server, never the database, receives archive"
    );
}

#[tokio::test]
async fn release_failure_preserves_durable_tombstone() {
    let f = Fixture::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = f.config.clone();
    config.server_url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let engine = Engine::open(f.store.clone(), Some(config))
        .unwrap()
        .unwrap();
    assert!(engine
        .release(&f.reference, "holder", "cut", 100)
        .await
        .is_err());
    assert!(f.reopen().released(&f.reference, "holder", "cut").unwrap());
}
