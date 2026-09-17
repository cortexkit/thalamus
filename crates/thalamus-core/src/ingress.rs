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

impl RequestStamp {
    /// Render the captured Unix millisecond clock in the canonical UTC wire profile.
    /// Out-of-profile years refuse rather than truncate or invent a replacement time.
    pub fn canonical_timestamp(&self) -> Result<String, &'static str> {
        let millis = self.request_observed_at_ms;
        if millis > 253_402_300_799_999 {
            return Err("request timestamp exceeds year 9999");
        }
        let seconds = millis / 1000;
        let days = seconds / 86_400;
        // Gregorian civil-date conversion using complete 400-year eras, with March
        // as the first month so leap days occur at the end of each calendar year.
        let shifted = days + 719_468;
        let era = shifted / 146_097;
        let day_of_era = shifted % 146_097;
        let year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let mut year = year_of_era + era * 400;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let month_from_march = (5 * day_of_year + 2) / 153;
        let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
        let month = if month_from_march < 10 {
            month_from_march + 3
        } else {
            month_from_march - 9
        };
        if month <= 2 {
            year += 1;
        }
        let within_day = seconds % 86_400;
        Ok(format!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
            within_day / 3600,
            (within_day % 3600) / 60,
            within_day % 60,
            millis % 1000
        ))
    }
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
        let request_sequence = self
            .issued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |issued| {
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
    fn d5_request_timestamp_matches_independent_utc_boundaries() {
        for (millis, expected) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (951_782_400_123, "2000-02-29T00:00:00.123Z"),
            (4_107_542_400_999, "2100-03-01T00:00:00.999Z"),
            (1_789_355_231_000, "2026-09-14T03:07:11.000Z"),
            (253_402_300_799_999, "9999-12-31T23:59:59.999Z"),
        ] {
            let stamp = RequestStamp {
                boot_id: Arc::from("clock-test"),
                request_sequence: 1,
                request_observed_at_ms: millis,
            };
            assert_eq!(stamp.canonical_timestamp().unwrap(), expected);
        }
        for millis in [253_402_300_800_000, u64::MAX] {
            let stamp = RequestStamp {
                boot_id: Arc::from("clock-test"),
                request_sequence: 1,
                request_observed_at_ms: millis,
            };
            assert!(stamp.canonical_timestamp().is_err());
        }
    }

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
