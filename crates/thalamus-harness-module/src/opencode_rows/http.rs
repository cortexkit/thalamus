use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Uri};
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use rusqlite::{params, OptionalExtension};

use super::{
    fail,
    scan::{escape, Snapshot},
    Busy, BusyResult, Engine, Release, Result,
};

pub(crate) fn validate_url(url: &str) -> Result<()> {
    let uri: Uri = url.parse()?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.host().is_none()
        || uri.query().is_some()
        || uri.authority().is_some_and(|a| a.as_str().contains('@'))
    {
        return fail("explicit HTTP(S) OpenCode server URL required");
    }
    Ok(())
}

/// Any HTTP response, including authentication failures, proves a live server.
/// A TCP listener that accepts but never sends headers is also not stopped.
pub(crate) async fn answers(url: &str) -> Result<bool> {
    let uri: Uri = url.parse()?;
    let host = uri.host().ok_or("missing server host")?;
    let port = uri
        .port_u16()
        .unwrap_or(if uri.scheme_str() == Some("https") {
            443
        } else {
            80
        });
    match tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::TcpStream::connect((host, port)),
    )
    .await
    {
        Ok(Ok(_)) => Ok(true),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused => Ok(false),
        _ => fail("receiver_busy: server availability could not be established"),
    }
}

async fn request(url: String, method: Method, body: Bytes) -> Result<Vec<u8>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_native_roots()?
            .https_or_http()
            .enable_http1()
            .build();
        let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(connector);
        let request = Request::builder()
            .method(method)
            .uri(url)
            .header("content-type", "application/json")
            .body(Full::new(body))?;
        let response = client.request(request).await?;
        if !response.status().is_success() {
            return fail("OpenCode HTTP request failed");
        }
        Ok(Limited::new(response.into_body(), 16 * 1024 * 1024)
            .collect()
            .await?
            .to_bytes()
            .to_vec())
    })
    .await?
}

impl Engine {
    /// Server status is authoritative when available. An unfinished stored turn
    /// without a server run is idle with an advisory open_turn_residue reason:
    /// OpenCode can continue that turn on its next prompt. Only when status is
    /// unavailable does an unfinished turn conservatively count as busy; without
    /// one the result is unknown. These observations cannot exclude a new prompt.
    pub async fn busy(&self, reference: &str) -> Result<BusyResult> {
        let snapshot = Snapshot::open_short(&self.config)?;
        let root = snapshot.lookup(reference)?.ok_or("unknown_ref")?;
        let crash_open = snapshot.crash_open(&root)?;
        let url = format!(
            "{}/session/status?directory={}",
            self.config.server_url.trim_end_matches('/'),
            escape(root.directory.as_bytes())
        );
        let status = match request(url, Method::GET, Bytes::new()).await {
            Ok(bytes) => {
                serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(&bytes).ok()
            }
            Err(_) => None,
        };
        let (state, reason) = match status {
            Some(status) if snapshot.any_status(&root, &status)? => (Busy::Busy, None),
            Some(_) => (Busy::Idle, crash_open.then_some("open_turn_residue")),
            None if crash_open => (Busy::Busy, None),
            None => (Busy::Unknown, None),
        };
        Ok(BusyResult { state, reason })
    }

    /// Archive is advisory: v1 GET /session still lists archived sessions; only
    /// /experimental/session hides them by default. v1 has no HTTP unarchive.
    /// Prompts remain possible, so release can never claim enforced=true.
    ///
    /// The durable tombstone precedes the HTTP call. Repeated calls retry a
    /// failed PATCH, but a confirmed archive is not sent again. An ambiguous
    /// network failure may therefore repeat the idempotent archive operation.
    pub async fn release(
        &self,
        reference: &str,
        holder: &str,
        cut_id: &str,
        archived_ms: u64,
    ) -> Result<Release> {
        let root = self.lookup(reference)?;
        let archived = self.connection(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO oc_rows_release(ref,holder,cut_id) VALUES (?1,?2,?3)",
                params![reference, holder, cut_id],
            )?;
            Ok(conn.query_row(
                "SELECT archived FROM oc_rows_release WHERE ref=?1 AND holder=?2 AND cut_id=?3",
                params![reference, holder, cut_id],
                |r| r.get::<_, bool>(0),
            )?)
        })?;
        if !archived {
            let url = format!(
                "{}/session/{}?directory={}",
                self.config.server_url.trim_end_matches('/'),
                escape(root.id.as_bytes()),
                escape(root.directory.as_bytes())
            );
            request(
                url,
                Method::PATCH,
                Bytes::from(serde_json::to_vec(
                    &serde_json::json!({"time":{"archived":archived_ms}}),
                )?),
            )
            .await?;
            self.connection(|conn| {
                conn.execute("UPDATE oc_rows_release SET archived=1 WHERE ref=?1 AND holder=?2 AND cut_id=?3", params![reference, holder, cut_id])?;
                Ok(())
            })?;
        }
        Ok(Release {
            enforced: false,
            archived: true,
        })
    }

    pub fn released(&self, reference: &str, holder: &str, cut_id: &str) -> Result<bool> {
        self.connection(|conn| {
            Ok(conn
                .query_row(
                    "SELECT 1 FROM oc_rows_release WHERE ref=?1 AND holder=?2 AND cut_id=?3",
                    params![reference, holder, cut_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some())
        })
    }
}
