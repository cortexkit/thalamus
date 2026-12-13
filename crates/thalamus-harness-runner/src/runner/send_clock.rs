//! Where one `session.send` spends its time before it answers its caller.
//!
//! A send passes through many functions before it answers (dispatch's checks, the host's
//! catch-up, the plan's hooks, the write that makes it durable, the hand-over to the
//! host, an observation of the session), and its caller waits through all of them. This
//! module times them without changing any of their signatures: the clock rides the
//! request's task ([`timed`]), each stage ends its part with [`mark`], and one line,
//! `send answered`, is logged when the send answers, with each part's microseconds.
//!
//! Outside a request timed this way, and for every method but `session.send`, the marks
//! do nothing. A send that is refused, or answered from the record of an earlier attempt,
//! logs the parts it reached. What the parts leave of `elapsed_us` is time after the
//! last mark: a send whose `delivery` is a list and which joins the running run waits
//! there, up to two seconds, for the host to store its message.

use std::cell::RefCell;
use std::future::Future;
use std::time::Instant;

/// The parts a send's time is split into:
/// - `admit`: dispatch's checks and the wait for the session's recovery;
/// - `catch_up`: taking in what the host stored since the runner last looked;
/// - `awaken`: resuming a parked session's host;
/// - `template`: working out the numbers a template's slots show;
/// - `gate`: waiting for the session's send gate and lock;
/// - `checks`: decoding and local refusal checks before catch-up, then the remaining
///   checks before the plan's hooks;
/// - `hook`: the plan's `pre_user` hooks;
/// - `prepare`: admitting a first send's plan, or reconciling a later send with the
///   session, and the observation made before the send is written;
/// - `write`: the transaction that stores the send and its run, after which a crash
///   loses nothing;
/// - `routing`: asking routing about the caller's account decision;
/// - `deliver`: handing the prompt to the host;
/// - `observe`: the observation after the hand-over, and building the answer.
const PARTS: [&str; 12] = [
    "admit", "catch_up", "awaken", "template", "gate", "checks", "hook", "prepare", "write",
    "routing", "deliver", "observe",
];

/// One request's clock. `session` is set once the request is known to be a send; a
/// request that never sets it logs nothing.
struct Clock {
    session: Option<String>,
    started: Instant,
    last: Instant,
    parts: [u64; PARTS.len()],
}

tokio::task_local! {
    /// The clock of the request this task is answering.
    static CLOCK: RefCell<Clock>;
}

/// Run `request`, a runner request's whole answer, with a send clock on its task, and
/// log the clock's line when it returns, however it returns.
pub(super) async fn timed<F: Future>(request: F) -> F::Output {
    let now = Instant::now();
    let clock = RefCell::new(Clock {
        session: None,
        started: now,
        last: now,
        parts: [0; PARTS.len()],
    });
    CLOCK
        .scope(clock, async {
            let answer = request.await;
            let _ = CLOCK.try_with(|clock| clock.borrow().log());
            answer
        })
        .await
}

/// Say that the request being answered is a send to `session`, so its clock is logged.
pub(super) fn begin(session: &str) {
    let _ = CLOCK.try_with(|clock| clock.borrow_mut().session = Some(session.to_owned()));
}

/// End the part called `name`, one of [`PARTS`]: the time since the part before it ended
/// is added to it. A part a send reaches twice holds the sum.
pub(super) fn mark(name: &str) {
    let _ = CLOCK.try_with(|clock| {
        let mut clock = clock.borrow_mut();
        let now = Instant::now();
        if let Some(index) = PARTS.iter().position(|part| *part == name) {
            clock.parts[index] =
                clock.parts[index].saturating_add(micros(now.duration_since(clock.last)));
        }
        clock.last = now;
    });
}

impl Clock {
    fn log(&self) {
        let Some(session) = &self.session else {
            return;
        };
        let [admit, catch_up, awaken, template, gate, checks, hook, prepare, write, routing, deliver, observe] =
            self.parts;
        tracing::info!(target: "runner", session = %session,
            elapsed_us = micros(self.started.elapsed()),
            admit_us = admit, catch_up_us = catch_up, awaken_us = awaken,
            template_us = template, gate_us = gate, checks_us = checks, hook_us = hook,
            prepare_us = prepare, write_us = write, routing_us = routing,
            deliver_us = deliver, observe_us = observe, "send answered");
    }
}

/// `time` in whole microseconds.
fn micros(time: std::time::Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A part reached twice holds both times, a name the clock doesn't know adds to no
    /// part, and marks outside a timed request do nothing.
    #[tokio::test]
    async fn marks_add_up_by_part_and_do_nothing_outside_a_timed_request() {
        mark("observe");
        begin("outside");
        let parts = timed(async {
            begin("s");
            std::thread::sleep(std::time::Duration::from_millis(2));
            mark("observe");
            std::thread::sleep(std::time::Duration::from_millis(2));
            mark("no such part");
            std::thread::sleep(std::time::Duration::from_millis(2));
            mark("observe");
            CLOCK.with(|clock| {
                let clock = clock.borrow();
                assert_eq!(clock.session.as_deref(), Some("s"));
                clock.parts
            })
        })
        .await;
        let observe = PARTS.iter().position(|part| *part == "observe").unwrap();
        assert!(parts[observe] >= 4_000, "both stretches count: {parts:?}");
        assert_eq!(
            parts.iter().sum::<u64>(),
            parts[observe],
            "no other part took time: {parts:?}"
        );
    }
}
