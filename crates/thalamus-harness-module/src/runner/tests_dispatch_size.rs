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
    for (method, size) in [
        ("session.send", future_size(Runner::send)),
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
