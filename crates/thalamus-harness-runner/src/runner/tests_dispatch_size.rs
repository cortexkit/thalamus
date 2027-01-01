//! The size of a request's future, [`Runner::dispatch`]. Every caller holds one while it
//! awaits a request, and a debug build sets stack aside for it at each place a caller
//! awaits one, so the operations whose state is far larger than the rest run boxed.

use super::{Runner, HOST_START_EXTENSION};
use std::mem::size_of;

/// The size of the future `method` returns, read from its type without calling it, so
/// no runner is needed.
fn future_size<A, B, C, F: std::future::Future>(_: impl FnOnce(A, B, C) -> F) -> usize {
    size_of::<F>()
}

/// A read served from the store during a held host's recovery is not in this list: it
/// runs its own send boxed, so its future is no larger than a request's and comparing
/// the two says nothing. Its size has a ceiling of its own
/// (`recovery_reads_do_not_inline_the_send_future_into_every_dispatch`).
#[test]
fn a_requests_future_is_smaller_than_its_largest_operations() {
    let dispatch = future_size(Runner::dispatch);
    // A send boxes the pass that does its work, so its own future says nothing here.
    let send = future_size(|runner: &'static Runner, binding, params| {
        runner.send_pass(binding, params, false, false)
    });
    for (method, size) in [
        ("session.send", send),
        (HOST_START_EXTENSION, future_size(Runner::host_start)),
        ("session.stop_all", future_size(Runner::stop_all)),
    ] {
        assert!(
            dispatch < size,
            "a request's future ({dispatch} bytes) holds {method}'s ({size} bytes) in place \
             of a box"
        );
    }
}

// An abort on the named thread means the dispatch chain grew. Measure this test with
// the stack tripwire (`STACK_TRIPWIRE_OUT` on this thread) before changing the bound;
// a bigger number without a measurement beside it is never the remedy. The debug
// tripwire peak is 792 KiB; adding a quarter and rounding up to 64 KiB gives 1,024 KiB.
// Windows puts more on the stack: there the debug build overflows 1,024 KiB and fits
// 1,280 KiB, on x64 and Arm alike. The release build fits 384 KiB.
const DISPATCH_STACK_BYTES: usize = if cfg!(windows) { 1536 } else { 1024 } * 1024;

#[test]
fn session_send_dispatch_stays_within_its_stack_budget() {
    std::thread::Builder::new()
        .name("session-send-dispatch-stack".into())
        .stack_size(DISPATCH_STACK_BYTES)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let fixture = super::stand_in::fixture();
                let binding = super::stand_in::owner();
                let request = serde_json::json!({
                    "method": "session.send",
                    "params": super::tests::send("hello", "stack-budget"),
                })
                .to_string();
                let answer = fixture
                    .runner
                    .dispatch(&binding, request.as_bytes())
                    .await
                    .unwrap();
                let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
                assert!(answer["run_id"].is_string(), "{answer}");
            });
        })
        .unwrap()
        .join()
        .unwrap();
}
