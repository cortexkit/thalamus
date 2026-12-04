//! Admission before spawning and shared limits for holder HTTP listeners.

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const HEADER_WITHIN: Duration = Duration::from_secs(5);
pub(super) const HTTP_BUFFER_BYTES: usize = 64 << 10;
pub(super) const BODY_WITHIN: Duration = Duration::from_secs(10);
const HTTP_BUSY: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 28\r\n\r\n{\"error\":\"connection_limit\"}";

pub(super) fn http() -> hyper::server::conn::http1::Builder {
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HEADER_WITHIN)
        .max_buf_size(HTTP_BUFFER_BYTES);
    builder
}

pub(super) fn refuse_connection(stream: TcpStream, response: &[u8]) {
    // The converted socket is still nonblocking. Do not spawn even a refusal task when
    // the listener is full, or wait for the socket to become writable.
    if let Ok(mut stream) = stream.into_std() {
        let _ = stream.write_all(response);
    }
}

pub(super) fn http_slot(
    slots: &Arc<Semaphore>,
    stream: TcpStream,
) -> Option<(TcpStream, OwnedSemaphorePermit)> {
    match slots.clone().try_acquire_owned() {
        Ok(slot) => Some((stream, slot)),
        Err(_) => {
            refuse_connection(stream, HTTP_BUSY);
            None
        }
    }
}

pub(super) struct Budget {
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

pub(super) struct Reservation {
    _slot: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl Budget {
    pub(super) fn new(slots: usize, bytes: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            bytes: Arc::new(Semaphore::new(bytes)),
        }
    }

    pub(super) fn reserve(&self, bytes: usize) -> Option<Reservation> {
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(bytes.try_into().ok()?)
            .ok()?;
        Some(Reservation {
            _slot: slot,
            _bytes: permit,
        })
    }
}
