use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use rand::{rngs::OsRng, RngCore};

use crate::capture::now_ms;

/// The largest request sequence representable by SQLite's INTEGER type.
pub const MAX_REQUEST_SEQUENCE: u64 = i64::MAX as u64;

/// Immutable timing and causal identity allocated before a request body is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestStamp {
    pub boot_id: Arc<str>,
    pub request_sequence: u64,
    pub request_observed_at_ms: u64,
}

/// Process-local allocator for request timing and command causal fences.
#[derive(Debug)]
pub struct IngressAllocator {
    boot_id: Arc<str>,
    issued: AtomicU64,
}

impl IngressAllocator {
    pub fn new() -> Self {
        let mut bytes = [0_u8; 16];
        OsRng.fill_bytes(&mut bytes);
        Self::with_boot_id(hex(&bytes))
    }

    pub fn with_boot_id(boot_id: impl Into<String>) -> Self {
        Self {
            boot_id: Arc::from(boot_id.into()),
            issued: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_issued(boot_id: impl Into<String>, issued: u64) -> Self {
        Self {
            boot_id: Arc::from(boot_id.into()),
            issued: AtomicU64::new(issued),
        }
    }

    /// Allocate a nonzero request sequence without wrapping. Exhaustion returns `None`.
    pub fn allocate(&self) -> Option<RequestStamp> {
        let request_sequence =
            crate::atomic_try_update(&self.issued, Ordering::SeqCst, Ordering::SeqCst, |issued| {
                (issued < MAX_REQUEST_SEQUENCE).then_some(issued + 1)
            })
            .ok()?
                + 1;
        Some(RequestStamp {
            boot_id: Arc::clone(&self.boot_id),
            request_sequence,
            request_observed_at_ms: now_ms(),
        })
    }

    /// Return the next sequence as an enqueue fence. `None` means this boot is exhausted.
    pub fn next_sequence(&self) -> Option<u64> {
        let issued = self.issued.load(Ordering::SeqCst);
        (issued < MAX_REQUEST_SEQUENCE).then_some(issued + 1)
    }

    pub fn boot_id(&self) -> Arc<str> {
        Arc::clone(&self.boot_id)
    }
}

impl Default for IngressAllocator {
    fn default() -> Self {
        Self::new()
    }
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocates_nonzero_monotonic_sequences() {
        let allocator = IngressAllocator::with_boot_id("boot-a");
        let first = allocator.allocate().unwrap();
        let second = allocator.allocate().unwrap();
        assert_eq!(first.request_sequence, 1);
        assert_eq!(second.request_sequence, 2);
        assert_eq!(&*first.boot_id, "boot-a");
        assert_eq!(allocator.next_sequence(), Some(3));
    }

    #[test]
    fn overflow_never_wraps_or_reopens_binding() {
        let allocator = IngressAllocator::with_issued("boot-a", MAX_REQUEST_SEQUENCE - 1);
        assert_eq!(
            allocator.allocate().unwrap().request_sequence,
            MAX_REQUEST_SEQUENCE
        );
        assert!(allocator.allocate().is_none());
        assert!(allocator.next_sequence().is_none());
    }
}
