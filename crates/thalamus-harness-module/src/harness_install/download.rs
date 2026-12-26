use std::{fs::File, time::Duration};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{body::Incoming, header, Request, Response, StatusCode, Uri};
use hyper_util::{
    client::legacy::{connect::Connect, Client},
    rt::TokioExecutor,
};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    time::{timeout_at, Instant},
};

use super::{DiscoverableHarness, ErrorCode, FailureCause, Fault, InstallError, Result};
use crate::upstream_tls::{connection_fault, fault_words};

/// A company's gateway can read the whole file before it answers with its first byte. The
/// job's row says meanwhile that the install runs. A proxy that doesn't answer is given up
/// sooner, by the connector itself.
const HEADERS: Duration = Duration::from_secs(5 * 60);
const IDLE: Duration = Duration::from_secs(60);
/// Long enough for some 200 MB over a slow line. A line that sends nothing ends sooner.
const TOTAL: Duration = Duration::from_secs(2 * 60 * 60);
/// More than any program needs. Holds for a list that names no size.
const MOST_BYTES: u64 = 1 << 30;

/// A point-in-time count for a running or failed download. The caller retains the last
/// report with the job; the download never waits for a status reader.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress {
    pub received_bytes: u64,
    pub total_bytes: Option<u64>,
}

/// Where a program is fetched from.
pub(super) struct Source {
    uri: Uri,
    /// The hosts to which the publisher may send a request on, once.
    sends_to: &'static [&'static str],
}

/// A place in which a publisher keeps its programs.
struct Place {
    harness: DiscoverableHarness,
    prefix: &'static str,
    sends_to: &'static [&'static str],
}

const PLACES: &[Place] = &[
    Place {
        harness: DiscoverableHarness::ClaudeCode,
        prefix: "https://registry.npmjs.org/@anthropic-ai/",
        sends_to: &[],
    },
    Place {
        harness: DiscoverableHarness::Antigravity,
        prefix: "https://github.com/google-antigravity/antigravity-cli/releases/download/",
        sends_to: &["release-assets.githubusercontent.com"],
    },
    Place {
        harness: DiscoverableHarness::Antigravity,
        prefix: "https://storage.googleapis.com/antigravity-public/antigravity-cli/",
        sends_to: &[],
    },
    Place {
        harness: DiscoverableHarness::OpenCode,
        prefix: "https://registry.npmjs.org/@opencode/",
        sends_to: &[],
    },
];

/// The packages of others that the sign-in plugins load. A list that names one more
/// needs a build that knows it.
const THIRD_PARTIES: &[&str] = &["jsonc-parser", "xdg-basedir", "xxhash-wasm", "zod"];

/// Where the list's `url` for `harness` is fetched. The list also names the file's digest;
/// this holds a mistake in the list to the publishers' own places.
pub(super) fn source(harness: DiscoverableHarness, url: &str) -> Result<Source> {
    #[cfg(test)]
    if let Ok(uri) = loopback_uri(url) {
        return Ok(Source { uri, sends_to: &[] });
    }
    let place = PLACES
        .iter()
        .find(|place| place.harness == harness && lies_under(place.prefix, url));
    let place = place.ok_or_else(|| failed("artifact URL is not its publisher's"))?;
    Source::new(url, place.sends_to)
}

/// Where the list's `url` for the package `name` of a sign-in plugin is fetched: npm's own
/// tarball of a package by CortexKit, or of one of the few others it knows.
pub(super) fn package_source(name: &str, url: &str) -> Result<Source> {
    let ours = name.strip_prefix("@cortexkit/");
    if !ours.is_some_and(|name| !name.contains('/')) && !THIRD_PARTIES.contains(&name) {
        return Err(failed(format!(
            "{name:?} is not a package that a sign-in plugin may bring"
        )));
    }
    #[cfg(test)]
    if let Ok(uri) = loopback_uri(url) {
        return Ok(Source { uri, sends_to: &[] });
    }
    if !lies_under(&format!("https://registry.npmjs.org/{name}/-/"), url) {
        return Err(failed(format!("URL of {name:?} is not npm's")));
    }
    Source::new(url, &[])
}

/// Whether `url` is an address under `prefix` and no other place, however it is written.
fn lies_under(prefix: &str, url: &str) -> bool {
    url.strip_prefix(prefix).is_some_and(|path| {
        path.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_./".contains(&byte))
            && !path.split('/').any(|part| matches!(part, "" | "." | ".."))
    })
}

impl Source {
    fn new(url: &str, sends_to: &'static [&'static str]) -> Result<Self> {
        let uri = url
            .parse()
            .map_err(|why| failed(format!("invalid artifact URL: {why}")))?;
        Ok(Self { uri, sends_to })
    }

    /// The address that `reply`, a redirect, sends a request on to.
    fn sent_on(&self, reply: &Response<Incoming>) -> Option<Uri> {
        let to = reply.headers().get(header::LOCATION)?.to_str().ok()?;
        let to: Uri = to.parse().ok()?;
        // The whole authority, so neither a port nor a user name comes along.
        let known = self.sends_to.contains(&to.authority()?.as_str());
        (known && to.scheme() == self.uri.scheme()).then_some(to)
    }

    async fn request<C>(&self, client: &Client<C, Empty<Bytes>>) -> Result<Response<Incoming>>
    where
        C: Connect + Clone + Send + Sync + 'static,
    {
        let get = async |uri: Uri| {
            let request = Request::get(uri)
                .header(header::CONNECTION, "close")
                .header(
                    header::USER_AGENT,
                    concat!("ck-thalamus-harness/", env!("CARGO_PKG_VERSION")),
                )
                .body(Empty::new())
                .map_err(|why| failed(why.to_string()))?;
            let reply = client.request(request).await;
            reply.map_err(|why| {
                let connection = connection_fault(&why);
                let words = fault_words(&why).unwrap_or_else(|| why.to_string());
                not_connected(&words, connection)
            })
        };
        let reply = get(self.uri.clone()).await?;
        match self.sent_on(&reply) {
            Some(to) => get(to).await,
            None => Ok(reply),
        }
    }

    #[cfg(test)]
    pub(super) fn sending_to(uri: Uri, hosts: &'static [&'static str]) -> Self {
        Self {
            uri,
            sends_to: hosts,
        }
    }
}

/// A stand-in for the publisher at one of the two literal loopback addresses.
#[cfg(test)]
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
    source: Source,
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
    // No retry and no cache. A stand-in on this computer is reached without TLS.
    builder
        .retry_canceled_requests(false)
        .pool_max_idle_per_host(0);
    let response = timeout_at(headers, async {
        if source.uri.scheme_str() == Some("https") {
            let connector = crate::upstream_tls::connector()
                .map_err(|why| failed(format!("cannot configure artifact TLS: {why}")))?;
            source.request(&builder.build(connector)).await
        } else {
            source.request(&builder.build_http()).await
        }
    })
    .await
    .map_err(|_| headers_deadline())??;
    if Instant::now() >= headers {
        return Err(headers_deadline());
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
    let most = size.unwrap_or(MOST_BYTES).min(MOST_BYTES);
    let too_long = |length: u64| length > most;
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

/// The error of a request that got no reply, because of `connection` where that is known.
pub(super) fn not_connected(words: &str, connection: Option<Fault>) -> InstallError {
    InstallError {
        connection,
        ..failed(format!("artifact request failed: {words}"))
    }
}

fn headers_deadline() -> InstallError {
    failed("artifact response headers did not arrive within 5 minutes")
}

fn total_deadline() -> InstallError {
    failed("artifact download did not complete within 2 hours")
}

fn body_deadline(idle: Instant, total: Instant) -> InstallError {
    if total <= idle {
        total_deadline()
    } else {
        failed("artifact body sent no bytes for 60 seconds")
    }
}

fn longer_than_listed() -> InstallError {
    failed("artifact body is longer than the size it may have")
        .because(FailureCause::ChecksumMismatch)
}

fn spool_failed(action: &str, why: std::io::Error) -> InstallError {
    let cause = FailureCause::of_io(&why, FailureCause::Internal);
    failed(format!("cannot {action} artifact: {why}")).because(cause)
}

fn failed(reason: impl Into<String>) -> InstallError {
    InstallError::new(ErrorCode::InstallFailed, reason).because(FailureCause::DownloadFailed)
}
