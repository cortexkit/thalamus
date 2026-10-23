//! Host-owned history is fetched only when a reader asks for a page or an anchor.
use super::super::*;
use serde_json::value::RawValue;
use thalamus_harness::read_surface::ReadError;

impl Runner {
    pub async fn history_page(
        &self,
        handle: &SessionHandle,
        before: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        page(
            &self.inner.http,
            &handle.native_id.0,
            before,
            limit,
            self.inner.options.http_timeout,
        )
        .await
    }

    pub async fn history_message(
        &self,
        handle: &SessionHandle,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        let lock = self.session(handle).map_err(|_| ReadError::NotAdmitted)?;
        let state = lock.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(ReadError::NotAdmitted);
        }
        message(
            &self.inner.http,
            &handle.native_id.0,
            mid,
            self.inner.options.http_timeout,
        )
        .await
    }
}

async fn page(
    http: &http::Http,
    session: &str,
    before: Option<&str>,
    limit: usize,
    timeout: Duration,
) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
    if limit == 0 || limit > 200 {
        return Err(ReadError::InvalidLimit);
    }
    // One lookahead supplies the explicit end without relying on response headers.
    let request_limit = limit + 1;
    let mut path = format!(
        "/session/{}/message?limit={request_limit}",
        http::segment(session)
    );
    if let Some(before) = before {
        path.push_str(&format!("&before={}", http::segment(before)));
    }
    let bytes = http
        .raw_json(&path, timeout)
        .await
        .map_err(|_| ReadError::TransportUnavailable)?
        .ok_or(ReadError::SessionGone)?;
    let mut rows: Vec<Box<RawValue>> =
        serde_json::from_slice(&bytes).map_err(|_| ReadError::TransportUnavailable)?;
    if rows.len() > limit + 1 {
        return Err(ReadError::TransportUnavailable);
    }
    for row in &rows {
        validate(row, session)?;
    }
    let more = rows.len() > limit;
    if more {
        rows.remove(0);
    }
    Ok((rows, more))
}

async fn message(
    http: &http::Http,
    session: &str,
    mid: &str,
    timeout: Duration,
) -> Result<Option<Box<RawValue>>, ReadError> {
    let path = format!(
        "/session/{}/message/{}",
        http::segment(session),
        http::segment(mid)
    );
    let Some(bytes) = http
        .raw_json(&path, timeout)
        .await
        .map_err(|_| ReadError::TransportUnavailable)?
    else {
        return Ok(None);
    };
    let row: Box<RawValue> =
        serde_json::from_slice(&bytes).map_err(|_| ReadError::TransportUnavailable)?;
    if validate(&row, session)?["info"]["id"] != mid {
        return Err(ReadError::TransportUnavailable);
    }
    Ok(Some(row))
}

fn validate(row: &RawValue, session: &str) -> Result<Value, ReadError> {
    let value: Value =
        serde_json::from_str(row.get()).map_err(|_| ReadError::TransportUnavailable)?;
    if value["info"]["sessionID"] != session
        || value["info"]["id"].as_str().is_none_or(str::is_empty)
        || value["info"]["time"]["created"].as_u64().is_none()
        || !value["parts"].is_array()
    {
        return Err(ReadError::TransportUnavailable);
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::server::conn::http1::Builder;
    use hyper::{body::Incoming, service::service_fn, Request, Response};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Counts {
        pages: AtomicUsize,
        points: AtomicUsize,
        rows: AtomicUsize,
    }
    fn row(n: usize) -> Value {
        serde_json::json!({"info":{"id":format!("msg_{n:012}"),"sessionID":"s1","role":"user","time":{"created":n+1000}},"parts":[]})
    }
    async fn server() -> (http::Http, Arc<Counts>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = ServerEndpoint {
            base_url: format!("http://{}/", listener.local_addr().unwrap()),
            password: "private".into(),
        };
        let counts = Arc::new(Counts {
            pages: AtomicUsize::new(0),
            points: AtomicUsize::new(0),
            rows: AtomicUsize::new(0),
        });
        let state = counts.clone();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let counts = state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let counts = counts.clone();
                        async move {
                            let mut status = 200;
                            let body = if req.uri().path() == "/session/s1/message" {
                                counts.pages.fetch_add(1, Ordering::SeqCst);
                                let query: std::collections::BTreeMap<_, _> = req
                                    .uri()
                                    .query()
                                    .unwrap_or("")
                                    .split('&')
                                    .filter_map(|p| p.split_once('='))
                                    .collect();
                                let limit = query
                                    .get("limit")
                                    .and_then(|n| n.parse::<usize>().ok())
                                    .unwrap_or(0);
                                let end = query
                                    .get("before")
                                    .map(|c| {
                                        let c: Value = serde_json::from_slice(
                                            &URL_SAFE_NO_PAD.decode(c).unwrap(),
                                        )
                                        .unwrap();
                                        let time = c["time"].as_u64().unwrap() as usize;
                                        let id = c["id"].as_str().unwrap();
                                        assert!(id.starts_with("msg"));
                                        let candidate = time.saturating_sub(1000).min(150_000);
                                        if candidate < 150_000
                                            && row(candidate)["info"]["id"].as_str().unwrap() < id
                                        {
                                            candidate + 1
                                        } else {
                                            candidate
                                        }
                                    })
                                    .unwrap_or(150_000);
                                let requested = if limit == 0 { end } else { end.min(limit) };
                                counts.rows.fetch_add(requested, Ordering::SeqCst);
                                // The fake has 150,000 identities but materializes only
                                // requested rows, just as an indexed host page does.
                                serde_json::to_string(
                                    &(end - requested..end).map(row).collect::<Vec<_>>(),
                                )
                                .unwrap()
                            } else {
                                counts.points.fetch_add(1, Ordering::SeqCst);
                                let id = req.uri().path().rsplit('/').next().unwrap();
                                if let Some(n) = id
                                    .strip_prefix("msg_")
                                    .and_then(|s| s.parse::<usize>().ok())
                                    .filter(|n| *n < 150_000)
                                {
                                    row(n).to_string()
                                } else {
                                    status = 404;
                                    "{}".into()
                                }
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (http::Http::new(endpoint, None).unwrap(), counts, task)
    }

    #[tokio::test]
    async fn history_page_reads_one_page() {
        let (http, counts, task) = server().await;
        let anchor = message(&http, "s1", "msg_000000100000", Duration::from_secs(2))
            .await
            .unwrap()
            .unwrap();
        let anchor: Value = serde_json::from_str(anchor.get()).unwrap();
        let before = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&serde_json::json!({"id":anchor["info"]["id"],"time":anchor["info"]["time"]["created"]})).unwrap());
        let result = page(&http, "s1", Some(&before), 50, Duration::from_secs(2)).await;
        assert_eq!(counts.pages.load(Ordering::SeqCst), 1);
        assert!(counts.points.load(Ordering::SeqCst) <= 1);
        assert_eq!(
            counts.rows.load(Ordering::SeqCst),
            51,
            "the HTTP query must bound the host read"
        );
        let (rows, more) = result.unwrap();
        assert_eq!(rows.len(), 50);
        assert!(more);
        assert_eq!(
            serde_json::from_str::<Value>(rows[0].get()).unwrap()["info"]["id"],
            "msg_000000099950"
        );
        task.abort();
    }

    #[tokio::test]
    async fn constructed_cursor_accepts_an_inclusive_id_fence_and_explicit_start() {
        let (http, _, task) = server().await;
        let before = URL_SAFE_NO_PAD.encode(br#"{"id":"msg_000000000000\u0000","time":1000}"#);
        let (rows, more) = page(&http, "s1", Some(&before), 50, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!more);
        assert!(message(&http, "s1", "missing", Duration::from_secs(2))
            .await
            .unwrap()
            .is_none());
        task.abort();
    }
}
