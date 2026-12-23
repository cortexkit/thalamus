use std::{fs::File, time::Duration};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{header, Request, StatusCode, Uri};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    time::{timeout_at, Instant},
};

use super::{ErrorCode, FailureCause, InstallError, Result};

const HEADERS: Duration = Duration::from_secs(30);
const IDLE: Duration = Duration::from_secs(60);
const TOTAL: Duration = Duration::from_secs(15 * 60);

/// A point-in-time count for a running or failed download. The caller retains the last
/// report with the job; the download never waits for a status reader.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress {
    pub received_bytes: u64,
    pub total_bytes: Option<u64>,
}

pub(super) fn loopback_uri(url: &str) -> Result<Uri> {
    if url.contains('#') {
        return Err(failed("artifact URL may not have a fragment"));
    }
    let uri: Uri = url
        .parse()
        .map_err(|why| failed(format!("invalid artifact URL: {why}")))?;
    if !matches!(uri.scheme_str(), Some("http" | "https")) {
        return Err(failed("artifact URL must use HTTP or HTTPS"));
    }
    let authority = uri
        .authority()
        .ok_or_else(|| failed("artifact URL has no authority"))?;
    let host = authority.host();
    if !matches!(host, "127.0.0.1" | "[::1]") {
        return Err(failed(
            "artifact host must be the literal 127.0.0.1 or [::1]",
        ));
    }
    match authority.as_str().strip_prefix(host) {
        Some("") => (),
        Some(port)
            if port.strip_prefix(':').is_some_and(|p| {
                !p.is_empty()
                    && p.bytes().all(|b| b.is_ascii_digit())
                    && p.parse::<u16>().is_ok_and(|n| n != 0)
            }) => {}
        _ => {
            return Err(failed(
                "artifact URL requires a valid port and no credentials",
            ))
        }
    }
    Ok(uri)
}

pub(super) async fn verified(
    uri: Uri,
    file: File,
    sha256: &str,
    // The size the signed list names, when it names one.
    size: Option<u64>,
    mut report: impl FnMut(DownloadProgress),
) -> Result<File> {
    let start = Instant::now();
    let headers = start + HEADERS;
    let total = start + TOTAL;
    let mut builder = Client::builder(TokioExecutor::new());
    // The connector is direct, with no proxy, retry, redirect or cache layer.
    builder
        .retry_canceled_requests(false)
        .pool_max_idle_per_host(0);
    let use_tls = uri.scheme_str() == Some("https");
    let request = Request::get(uri)
        .header(header::CONNECTION, "close")
        .header(
            header::USER_AGENT,
            concat!("ck-thalamus-harness/", env!("CARGO_PKG_VERSION")),
        )
        .body(Empty::<Bytes>::new())
        .map_err(|why| failed(why.to_string()))?;
    let response = timeout_at(headers, async {
        let response = if use_tls {
            let tls = tokio::task::spawn_blocking(crate::upstream_tls::config)
                .await
                .map_err(|why| failed(format!("cannot prepare artifact TLS: {why}")))?
                .map_err(|why| failed(format!("cannot configure artifact TLS: {why}")))?;
            let connector = HttpsConnectorBuilder::new()
                .with_tls_config(tls)
                .https_only()
                .enable_http1()
                .build();
            builder.build(connector).request(request).await
        } else {
            builder.build_http().request(request).await
        };
        response.map_err(|why| failed(format!("artifact request failed: {why}")))
    })
    .await
    .map_err(|_| failed("artifact response headers did not arrive within 30 seconds"))??;
    if Instant::now() >= headers {
        return Err(failed(
            "artifact response headers did not arrive within 30 seconds",
        ));
    }
    match response.status() {
        StatusCode::OK => (),
        code if code.is_redirection() => {
            return Err(failed(format!("artifact URL redirected: {code}")))
        }
        code => return Err(failed(format!("artifact request returned {code}"))),
    }

    let mut progress = DownloadProgress {
        received_bytes: 0,
        total_bytes: response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|length| length.to_str().ok()?.parse().ok()),
    };
    if progress.total_bytes.is_some() {
        report(progress);
    }
    let too_long = |length: u64| size.is_some_and(|size| length > size);
    if progress.total_bytes.is_some_and(too_long) {
        return Err(longer_than_listed());
    }
    let mut file = tokio::fs::File::from_std(file);
    let mut digest = Sha256::new();
    let mut body = response.into_body();
    let mut idle = Instant::now() + IDLE;
    loop {
        let next = idle.min(total);
        if Instant::now() >= next {
            return Err(body_deadline(idle, total));
        }
        let frame = timeout_at(next, body.frame())
            .await
            .map_err(|_| body_deadline(idle, total))?;
        if Instant::now() >= next {
            return Err(body_deadline(idle, total));
        }
        let Some(frame) = frame else { break };
        let frame = frame.map_err(|why| failed(format!("cannot read artifact body: {why}")))?;
        let Ok(bytes) = frame.into_data() else {
            continue;
        };
        if bytes.is_empty() {
            continue;
        }
        idle = Instant::now() + IDLE;
        progress.received_bytes += bytes.len() as u64;
        report(progress);
        // Refused before it is written, so a wrong or endless body can't fill the disk.
        if too_long(progress.received_bytes) {
            return Err(longer_than_listed());
        }
        digest.update(&bytes);
        timeout_at(total, file.write_all(&bytes))
            .await
            .map_err(|_| total_deadline())?
            .map_err(|why| spool_failed("spool", why))?;
    }

    if !format!("{:x}", digest.finalize()).eq_ignore_ascii_case(sha256) {
        return Err(
            failed("downloaded artifact SHA-256 does not match the list")
                .because(FailureCause::ChecksumMismatch),
        );
    }
    timeout_at(total, async {
        file.flush().await?;
        file.rewind().await
    })
    .await
    .map_err(|_| total_deadline())?
    .map_err(|why| spool_failed("rewind", why))?;
    if Instant::now() >= total {
        return Err(total_deadline());
    }
    Ok(file.into_std().await)
}

fn total_deadline() -> InstallError {
    failed("artifact download did not complete within 15 minutes")
}

fn body_deadline(idle: Instant, total: Instant) -> InstallError {
    if total <= idle {
        total_deadline()
    } else {
        failed("artifact body sent no bytes for 60 seconds")
    }
}

fn longer_than_listed() -> InstallError {
    failed("artifact body is longer than the size in the list")
        .because(FailureCause::ChecksumMismatch)
}

fn spool_failed(action: &str, why: std::io::Error) -> InstallError {
    let cause = FailureCause::of_io(&why, FailureCause::Internal);
    failed(format!("cannot {action} artifact: {why}")).because(cause)
}

fn failed(reason: impl Into<String>) -> InstallError {
    InstallError::new(ErrorCode::InstallFailed, reason).because(FailureCause::DownloadFailed)
}
