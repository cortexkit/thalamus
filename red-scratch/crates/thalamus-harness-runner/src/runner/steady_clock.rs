//! Whether the computer's date can be trusted enough to erase a chat by it.
//!
//! An empty clock battery or a virtual machine can put the date far ahead for a moment, and
//! every chat with a time limit then looks long past it. Erasing can't be undone, so an
//! expiry waits until the module has seen the date run evenly for an hour. The module
//! can't know what was before its start, so the hour also begins there.

use std::{sync::Mutex, time::Duration};
use tokio::time::Instant;

const STEADY: Duration = Duration::from_secs(3600);
/// Time synchronisation corrects by less than this in the ordinary course.
const JUMP_MS: u64 = 60_000;

pub(super) struct SteadyClock(Mutex<Seen>);

struct Seen {
    /// When the date began to run evenly.
    since: Instant,
    /// The last look: the date, and the time that doesn't follow it.
    wall_ms: u64,
    at: Instant,
}

impl SteadyClock {
    pub(super) fn new(wall_ms: u64) -> Self {
        let at = Instant::now();
        Self(Mutex::new(Seen {
            since: at,
            wall_ms,
            at,
        }))
    }

    /// How long the date `now` gives must still run evenly; zero once it did for the hour.
    /// A computer's sleep looks like a jump, and starts the hour again.
    pub(super) fn remaining(&self, now: impl FnOnce() -> u64) -> Duration {
        let mut seen = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let (wall_ms, at) = (now(), Instant::now());
        let passed = u64::try_from((at - seen.at).as_millis()).unwrap_or(u64::MAX);
        if wall_ms.abs_diff(seen.wall_ms.saturating_add(passed)) > JUMP_MS {
            seen.since = at;
        }
        (seen.wall_ms, seen.at) = (wall_ms, at);
        STEADY.saturating_sub(at - seen.since)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: u64 = 3_600_000;
    const YEAR: u64 = 365 * 24 * HOUR;

    #[tokio::test(start_paused = true)]
    async fn the_date_is_trusted_an_hour_after_the_start_and_after_each_jump() {
        let mut wall = 1_000 * HOUR;
        let clock = SteadyClock::new(wall);
        let minutes = async |wall: &mut u64, minutes: u64| {
            for _ in 0..minutes {
                tokio::time::advance(Duration::from_secs(60)).await;
                *wall += 60_000;
                clock.remaining(|| *wall);
            }
            clock.remaining(|| *wall)
        };
        assert_eq!(minutes(&mut wall, 59).await, Duration::from_secs(60));
        assert_eq!(minutes(&mut wall, 1).await, Duration::ZERO);
        // An ordinary correction of the time doesn't count.
        wall += 30_000;
        assert_eq!(clock.remaining(|| wall), Duration::ZERO);

        for jump in [YEAR as i64, -(YEAR as i64)] {
            wall = wall.checked_add_signed(jump).unwrap();
            assert_eq!(clock.remaining(|| wall), STEADY);
            assert_eq!(minutes(&mut wall, 59).await, Duration::from_secs(60));
            assert_eq!(minutes(&mut wall, 1).await, Duration::ZERO);
        }
    }
}
