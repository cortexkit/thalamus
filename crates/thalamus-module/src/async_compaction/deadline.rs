//! Claude Code's HTTP timers bound provider pauses even when Setup allows a
//! longer ceiling wait. Reserve time to obtain upstream headers after the pause.

use super::contract::ride::Overflow;
use std::time::Duration;
use tokio::time::Instant;

pub const FIRST_BYTE: Duration = Duration::from_secs(360);
pub const HEADERS_IDLE: Duration = Duration::from_secs(180);
const FORWARD_RESERVE: Duration = Duration::from_secs(10);

pub struct RequestBudget {
    first_byte_deadline: Instant,
}
impl RequestBudget {
    pub fn observed_at_ms(observed: u64, now: u64) -> Self {
        let age = Duration::from_millis(now.saturating_sub(observed)).min(FIRST_BYTE);
        match Instant::now().checked_sub(age) {
            Some(start) => Self::admitted_at(start),
            None => Self {
                first_byte_deadline: Instant::now(),
            },
        }
    }
    pub fn admitted_at(start: Instant) -> Self {
        Self {
            first_byte_deadline: start + FIRST_BYTE,
        }
    }
    pub fn pause_ms(&self, requested_ms: u64) -> Option<u64> {
        self.remaining_ms()
            .map(|remaining| requested_ms.min(300_000).min(remaining))
            .filter(|wait| *wait > 0)
    }
    pub fn remaining_ms(&self) -> Option<u64> {
        let remaining = self
            .first_byte_deadline
            .checked_duration_since(Instant::now())?;
        let available = remaining.checked_sub(FORWARD_RESERVE)?;
        let cap = u64::try_from(available.as_millis()).unwrap_or(u64::MAX);
        (cap > 0).then_some(cap)
    }
}

/// Only an explicit prompt-overflow error permits an overflow ride. The model
/// catalogue is not evidence of a limit stated by Anthropic's response.
pub fn overflow(message: &str) -> Option<Overflow> {
    if !message.contains("prompt is too long") {
        return None;
    }
    let reported_limit_tokens = message.split_once("tokens > ").and_then(|(_, after)| {
        let (number, rest) = after.split_once(' ')?;
        (rest.starts_with("maximum") && number.bytes().all(|b| b.is_ascii_digit()))
            .then(|| number.parse().ok())
            .flatten()
    });
    let mut overflow = Overflow::new();
    overflow.reported_limit_tokens = reported_limit_tokens;
    Some(overflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn ceiling_wait_stays_inside_claude_code_first_byte_deadline() {
        let budget = RequestBudget::admitted_at(Instant::now());
        assert_eq!(budget.pause_ms(u64::MAX), Some(300_000));
        tokio::time::advance(Duration::from_secs(200)).await;
        assert_eq!(budget.pause_ms(300_000), Some(150_000));
        tokio::time::advance(Duration::from_secs(150)).await;
        assert_eq!(budget.pause_ms(1), None);
        assert_eq!(HEADERS_IDLE, Duration::from_secs(180));
    }

    #[test]
    fn overflow_limit_comes_only_from_anthropic_error_text() {
        assert_eq!(
            overflow("prompt is too long: 213082 tokens > 200000 maximum")
                .unwrap()
                .reported_limit_tokens,
            Some(200000)
        );
        assert_eq!(
            overflow("prompt is too long")
                .unwrap()
                .reported_limit_tokens,
            None
        );
        assert_eq!(
            overflow("prompt is too long: 213082 tokens")
                .unwrap()
                .reported_limit_tokens,
            None
        );
        assert_eq!(
            overflow("prompt is too long: 213082 tokens > unknown maximum")
                .unwrap()
                .reported_limit_tokens,
            None
        );
        assert_eq!(overflow("rate limited"), None);
    }
}
