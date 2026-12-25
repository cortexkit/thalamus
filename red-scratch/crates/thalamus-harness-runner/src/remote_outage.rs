use std::sync::atomic::{AtomicBool, Ordering};

/// A remote's outage ends only when that remote answers. No lock is needed across a call.
#[derive(Default)]
pub(crate) struct Outage(AtomicBool);

impl Outage {
    pub(crate) fn observe(&self, remote: &'static str, answered: bool) {
        let unavailable = !answered;
        if self.0.swap(unavailable, Ordering::Relaxed) != unavailable {
            if answered {
                tracing::info!(target: "remote_availability", remote, "remote answered again");
            } else {
                tracing::warn!(target: "remote_availability", remote, "remote did not answer");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::{layer::Context, prelude::*, Layer};

    #[derive(Clone, Default)]
    struct Levels(Arc<Mutex<Vec<Level>>>);

    impl<S: Subscriber> Layer<S> for Levels {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "remote_availability" {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
        }
    }

    #[test]
    fn budget_release_outage_logs_once_until_each_remote_recovers() {
        let budget = Outage::default();
        let routing = Outage::default();
        let fusiform = Outage::default();
        let levels = Levels::default();
        let subscriber = tracing_subscriber::registry().with(levels.clone());
        tracing::subscriber::with_default(subscriber, || {
            for answered in [false, false, false, true, false] {
                budget.observe("budget owner", answered);
            }
            fusiform.observe("Fusiform", false);
            budget.observe("budget owner", false);
            fusiform.observe("Fusiform", true);
            routing.observe("routing", false);
            budget.observe("budget owner", false);
        });
        use Level as L;
        assert_eq!(
            *levels.0.lock().unwrap(),
            [L::WARN, L::INFO, L::WARN, L::WARN, L::INFO, L::WARN]
        );
    }
}
