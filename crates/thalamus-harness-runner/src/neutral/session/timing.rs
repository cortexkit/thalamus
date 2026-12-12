//! Where a compaction step's time goes, for the step-cost measurements
//! (`runner::compaction::cost_tests`). A span times one named phase from its creation to
//! its drop. Test builds add each span's time to the recorder in `crate::step_cost`
//! while a measurement records; other builds compile spans to nothing, so the shipped
//! module pays nothing for them.

/// One timed phase; see the module notes.
#[must_use = "a span times the phase until it is dropped"]
pub struct Span {
    #[cfg(any(test, feature = "test-seams"))]
    name: &'static str,
    #[cfg(any(test, feature = "test-seams"))]
    started: std::time::Instant,
}

/// Start timing phase `name`; the phase ends when the span is dropped.
#[inline]
pub fn span(name: &'static str) -> Span {
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = name;
    Span {
        #[cfg(any(test, feature = "test-seams"))]
        name,
        #[cfg(any(test, feature = "test-seams"))]
        started: std::time::Instant::now(),
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Drop for Span {
    fn drop(&mut self) {
        crate::step_cost::phase(self.name, self.started.elapsed());
    }
}
