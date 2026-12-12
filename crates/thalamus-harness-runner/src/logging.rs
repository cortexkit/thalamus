//! The runner's timing helpers, which the module's step log lines also use.

/// Milliseconds since `started`, for the timings the module logs.
pub fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// How long a model request's compaction step waited on its session's compaction
/// provider, by the kind of call, each summed over the calls of that kind and `None`
/// when the step made none. A call that failed or ran out of time counts the time it
/// took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProviderWaits {
    /// The round trips of its Setup calls.
    pub setup_ms: Option<u64>,
    /// Its waits for a ride's view.
    pub ride_ms: Option<u64>,
}

impl ProviderWaits {
    /// These and `other`, each kind summed.
    // The harness module's step log sums waits through this; it is not `std::ops::Add`.
    #[allow(clippy::should_implement_trait)]
    pub fn add(self, other: Self) -> Self {
        let sum = |a: Option<u64>, b: Option<u64>| match (a, b) {
            (Some(a), Some(b)) => Some(a.saturating_add(b)),
            (a, b) => a.or(b),
        };
        Self {
            setup_ms: sum(self.setup_ms, other.setup_ms),
            ride_ms: sum(self.ride_ms, other.ride_ms),
        }
    }
}

/// Captures of what the runner logs, for its own tests and the harness module's.
#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    /// One logged event: its target, its message and every other field, as text.
    #[derive(Clone, Debug, PartialEq)]
    pub struct Logged {
        pub target: String,
        pub message: String,
        pub fields: BTreeMap<String, String>,
    }

    /// Every event logged on this thread with a message in `messages`, while it is in
    /// scope ([`crate::test_tracing::enter`]).
    #[derive(Clone, Default)]
    pub struct Lines {
        messages: &'static [&'static str],
        pub logged: Arc<Mutex<Vec<Logged>>>,
    }

    impl Lines {
        pub fn of(messages: &'static [&'static str]) -> (Self, crate::test_tracing::Guard) {
            let lines = Self {
                messages,
                logged: Arc::default(),
            };
            let guard = crate::test_tracing::enter(lines.clone());
            (lines, guard)
        }

        pub fn taken(&self) -> Vec<Logged> {
            std::mem::take(&mut *self.logged.lock().unwrap())
        }
    }

    impl crate::test_tracing::Capture for Lines {
        fn event(&self, event: &tracing::Event<'_>) {
            struct Visit<'a>(&'a mut BTreeMap<String, String>);
            impl tracing::field::Visit for Visit<'_> {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name().into(), value.into());
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
            }
            let mut fields = BTreeMap::new();
            event.record(&mut Visit(&mut fields));
            let message = fields.remove("message").unwrap_or_default();
            if self.messages.contains(&message.as_str()) {
                self.logged.lock().unwrap().push(Logged {
                    target: event.metadata().target().into(),
                    message,
                    fields,
                });
            }
        }
    }

    /// A field list as [`Logged::fields`] holds it.
    pub fn fields(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into()))
            .collect()
    }
}
