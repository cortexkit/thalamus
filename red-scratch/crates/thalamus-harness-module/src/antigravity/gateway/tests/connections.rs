//! How many connections the gateway serves, and what one too many is told.
use super::super::listen::{FIRST_REQUEST_WITHIN, MAX_CONNECTIONS, MAX_UNPROVEN};
use super::*;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SOON: Duration = Duration::from_secs(10);

impl Fixture {
    async fn connect(&self) -> TcpStream {
        let address = self.gateway.url().replace("http://", "");
        TcpStream::connect(address).await.unwrap()
    }

    /// The status a chat's request for its models gets.
    async fn models(&self, key: &str) -> StatusCode {
        let asked = self.call(Method::GET, MODELS, Some(key), Value::Null);
        tokio::time::timeout(SOON, asked)
            .await
            .expect("the gateway never answered")
            .0
    }

    /// Chats whose requests wait for an account, each on a connection of its own.
    async fn waiting(&self, chats: usize) -> JoinSet<()> {
        *self.services.waits.lock().unwrap() = Some(Arc::default());
        let mut held = JoinSet::new();
        for n in 0..chats {
            let key = format!("key-{n}");
            let run = binding(&format!("run-{n}"));
            self.gateway
                .register_session(format!("chat-{n}"), key.clone(), run);
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("{}{GENERATE}", self.gateway.url()))
                .header(SESSION_HEADER, key)
                .body(Full::new(Bytes::from(planner().to_string())))
                .unwrap();
            held.spawn(async move {
                let client = Client::builder(TokioExecutor::new()).build_http();
                let _ = client.request(request).await;
            });
            tokio::time::timeout(SOON, self.services.waiting.notified())
                .await
                .unwrap_or_else(|_| panic!("chat {n} never got to the gateway"));
        }
        held
    }
}

/// Everything the gateway answers on `stream` until it closes the connection.
async fn answer(mut stream: TcpStream) -> String {
    let mut text = Vec::new();
    let read = stream.read_to_end(&mut text);
    let read = tokio::time::timeout(FIRST_REQUEST_WITHIN + SOON, read).await;
    read.expect("the gateway kept the connection").unwrap();
    String::from_utf8(text).unwrap()
}

#[tokio::test]
async fn chats_that_wait_for_an_account_leave_room_for_the_others() {
    let fixture = Fixture::new(vec![success()], IdentityRender).await;
    let _held = fixture.waiting(40).await;
    assert_eq!(fixture.models(KEY).await, StatusCode::OK);
}

/// One request too many is answered, with all of it read, and goes through once there is room.
#[tokio::test]
async fn a_chat_above_the_limit_is_told_so() {
    let fixture = Fixture::new(vec![], IdentityRender).await;
    let mut held = fixture.waiting(MAX_CONNECTIONS).await;
    let mut body = planner();
    body["padding"] = json!("x".repeat(4 * 1024 * 1024));
    let (status, told) = tokio::time::timeout(SOON, fixture.generate(body))
        .await
        .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let told: Value = serde_json::from_slice(&told).unwrap();
    assert_eq!(told["error"]["status"], "UNAVAILABLE", "{told}");
    held.shutdown().await;
    let there_is_room = async {
        while fixture.models(KEY).await != StatusCode::OK {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(SOON, there_is_room).await.unwrap();
}

/// Ask for the models on the open connection `chat`, and read the whole answer.
async fn ask(chat: &mut TcpStream) {
    let ask = format!("GET {MODELS} HTTP/1.1\r\nhost: x\r\n{SESSION_HEADER}: {KEY}\r\n\r\n");
    chat.write_all(ask.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    while !answer.ends_with(b"}]}") {
        let byte = tokio::time::timeout(SOON, chat.read_u8()).await;
        answer.push(byte.expect("no answer").unwrap());
    }
    assert!(answer.starts_with(b"HTTP/1.1 200"));
}

/// Another program holds as many connections as it likes without a key: a running chat
/// notices nothing, and the program is let go within seconds.
#[tokio::test]
async fn connections_without_a_key_dont_hold_the_chats_places() {
    let fixture = Fixture::new(vec![], IdentityRender).await;
    let mut chat = fixture.connect().await;
    ask(&mut chat).await;
    let began = tokio::time::Instant::now();
    let mut silent = Vec::new();
    for _ in 0..MAX_UNPROVEN {
        silent.push(fixture.connect().await);
    }
    // One more isn't left waiting: it is told that there is no room.
    let mut excess = fixture.connect().await;
    let request = format!("GET {MODELS} HTTP/1.1\r\nhost: x\r\n\r\n");
    excess.write_all(request.as_bytes()).await.unwrap();
    let told = answer(excess).await;
    assert!(told.starts_with("HTTP/1.1 503"), "{told}");
    ask(&mut chat).await;
    for stream in silent {
        assert_eq!(answer(stream).await, "");
    }
    assert!(began.elapsed() < FIRST_REQUEST_WITHIN * 2);
    assert_eq!(fixture.models(KEY).await, StatusCode::OK);
}

/// A chat's connection stays for its later requests after the time for the first.
#[tokio::test]
async fn a_connection_that_showed_a_key_outlives_the_time_for_the_first_request() {
    let fixture = Fixture::new(vec![], IdentityRender).await;
    let mut chat = fixture.connect().await;
    ask(&mut chat).await;
    tokio::time::sleep(FIRST_REQUEST_WITHIN + Duration::from_secs(1)).await;
    ask(&mut chat).await;
}
