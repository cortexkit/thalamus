use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn response(
    raw: &'static str,
    prompt: bool,
    hold: bool,
    cap: usize,
) -> Result<Option<Value>, ClientError> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Http::new(ServerEndpoint {
        base_url: format!("http://{}", listener.local_addr().unwrap()),
        password: "fixture".into(),
    })
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 4096];
        assert_ne!(stream.read(&mut bytes).await.unwrap(), 0);
        stream.write_all(raw.as_bytes()).await.unwrap();
        if hold {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
    let path = if prompt {
        "/api/session/ses_1/prompt"
    } else {
        "/api/session"
    };
    let result = client
        .json_sent(
            "POST",
            path,
            b"{}".to_vec().into(),
            Duration::from_millis(100),
            cap,
            None,
            None,
        )
        .await;
    server.abort();
    result
}

#[tokio::test]
async fn prompt_errors_distinguish_answered_failures_from_unanswered_posts() {
    for (raw, hold, cap, expected) in [
        (
            "HTTP/1.1 500 Error\r\ncontent-length: 0\r\n\r\n",
            false,
            1024,
            "InvalidResponse",
        ),
        (
            "HTTP/1.1 404 Gone\r\ncontent-length: 0\r\n\r\n",
            false,
            1024,
            "Gone",
        ),
        (
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 1\r\n\r\nx",
            false,
            1024,
            "InvalidResponse",
        ),
        (
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 20\r\n\r\nx",
            false,
            1024,
            "Transport",
        ),
        (
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
            false,
            1,
            "TooLarge",
        ),
        (
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 20\r\n\r\n",
            true,
            1024,
            "Transport",
        ),
    ] {
        let error = response(raw, true, hold, cap).await.unwrap_err();
        assert_eq!(format!("{error:?}"), format!("PromptAnswered({expected})"));
    }
    for hold in [false, true] {
        let error = response("", true, hold, 1024).await.unwrap_err();
        assert!(matches!(error, ClientError::Transport), "{error:?}");
    }
}

#[tokio::test]
async fn non_prompt_routes_keep_their_error_classification() {
    let error = response(
        "HTTP/1.1 500 Error\r\ncontent-length: 0\r\n\r\n",
        false,
        false,
        1024,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ClientError::InvalidResponse));
    assert!(response(
        "HTTP/1.1 404 Gone\r\ncontent-length: 0\r\n\r\n",
        false,
        false,
        1024
    )
    .await
    .unwrap()
    .is_none());
    let error = response(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 20\r\n\r\nx",
        false,
        false,
        1024,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ClientError::Transport));
}
