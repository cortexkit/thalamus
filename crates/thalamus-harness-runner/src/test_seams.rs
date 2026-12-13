//! The switch for test behaviour that would act by itself once compiled in.
//!
//! Most of the runner's test seams (counters, hooks, pauses) do nothing until a test
//! arms them, so the harness module's tests compile them in through the `test-seams`
//! feature. A few would act unasked, such as exporting to a shared test folder instead
//! of the data home. Those consult [`on`]: always true in the runner's own unit tests,
//! as before the runner had its own crate; in a `test-seams` build (the harness
//! module's tests, and the module binary those tests launch) false until a test calls
//! [`switch_on`], so that binary behaves like a shipped one.

#[cfg(all(feature = "test-seams", not(test)))]
static ON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether the self-acting test behaviour acts in this process.
pub fn on() -> bool {
    #[cfg(test)]
    return true;
    #[cfg(not(test))]
    ON.load(std::sync::atomic::Ordering::SeqCst)
}

/// Turn the self-acting test behaviour on for the rest of this process. A test that
/// relies on it calls this first; it never turns off again, matching the time when the
/// behaviour was simply compiled into every test of the crate.
#[cfg(feature = "test-seams")]
pub fn switch_on() {
    #[cfg(not(test))]
    ON.store(true, std::sync::atomic::Ordering::SeqCst);
}
