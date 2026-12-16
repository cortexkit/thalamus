//! Named points where a test can stop one thread of the runner, to force an interleaving
//! of two threads without sleeping. A test arms a point on the thread that will reach it
//! ([`on`]); the code calls [`at`] there, which runs the armed hook once, on that thread
//! only. Unarmed points, and points on threads that armed nothing, do nothing.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Point {
    /// In [`super::Store::write`], right after the transaction committed and before any of
    /// the work that follows the commit, while every guard the transaction took (and any
    /// guard its caller moved out of the transaction) is still held.
    WriteCommitted,
    /// In live event intake (`Runner::ingest_events`), after the control run's display
    /// orders were taken and before the store write that records the controls.
    IngestBeforeWrite,
    /// In that intake's store write, with the store's writer held, just before the write
    /// locks `Runner::live_events`.
    IngestBeforeDisplayLock,
}

type Hook = (Point, Box<dyn FnOnce()>);

thread_local! {
    static ARMED: std::cell::RefCell<Vec<Hook>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Run the hook armed for `point` on this thread, if any, once.
pub fn at(point: Point) {
    let hook = ARMED.with_borrow_mut(|armed| {
        armed
            .iter()
            .position(|(at, _)| *at == point)
            .map(|index| armed.remove(index).1)
    });
    if let Some(run) = hook {
        run();
    }
}

/// Run `hook` the next time this thread reaches `point`.
pub fn on(point: Point, hook: impl FnOnce() + 'static) {
    ARMED.with_borrow_mut(|armed| armed.push((point, Box::new(hook))));
}
