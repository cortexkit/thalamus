//! Switches the Claude Code host's tests set to hold it in a given state: shared,
//! process-wide records keyed by session, read by the host where the behaviour they
//! change happens. None of them exists outside test builds.

use std::sync::{Arc, Mutex};

/// For tests: how many passes each session's follower has made, by session id.
pub(super) static FOLLOW_PASSES: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: how many times a pass read the runner's whole entry index, by session id.
pub(crate) static INDEX_READS: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: sessions, by reference, whose model requests the gateway sends as Claude
/// Code wrote them (apart from tool names), as builds before the gateway rendered each
/// request from the plan did, so a test can hold the requests such a build sent.
pub(crate) static AS_WRITTEN: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: the text the gateway takes Claude Code to send for a session's plan, by
/// session reference, in place of the one it reads.
pub(crate) static PLAN_TEXTS: Mutex<std::collections::BTreeMap<String, String>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: how many main requests of each session, by session reference, ended with a
/// row Claude Code wrote to go on with its running turn, so planned no run start.
pub(crate) static CONTINUATIONS: Mutex<std::collections::BTreeMap<String, u32>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: sessions whose follower keys every entry by its content hash
/// ([`super::journal::EntryRef::hash_mid`]), by session reference, as builds before
/// provider message ids did, so a test can hold the history such a build stored.
pub(crate) static HASH_IDS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: a delivery held between its hand-over (the ledger's `HandedToHost`
/// transition) and its stdin write. The delivery adds a permit to `reached` once it is
/// there, and waits for one on `go`.
pub(crate) struct DeliverPause {
    pub(crate) reached: tokio::sync::Semaphore,
    pub(crate) go: tokio::sync::Semaphore,
}

/// For tests: the next delivery to each session, by session reference, that pauses as
/// [`DeliverPause`] says.
pub(crate) static DELIVER_PAUSES: Mutex<std::collections::BTreeMap<String, Arc<DeliverPause>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: the sessions, by reference, whose passes over the session file wait: a
/// pass ends at once, marked to run again, until the session is taken out of this list.
/// Other readers of the file read it meanwhile.
pub(crate) static PAUSED_PASSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose Claude Code process the test plays. A delivery
/// takes the session's process to be running without starting one (its stdin line goes
/// nowhere), and the test tells the host what that process wrote to its stdout
/// ([`ClaudeCodeHost::played_stdout`]) and to its session file.
pub(crate) static PLAYED_PROCESSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process isn't told its tools changed
/// when a plan change's tools are put on it, as if it had no event stream open, so it is
/// started again on them instead.
pub(crate) static SUPPRESSED_RELISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose process can't be started on a plan change's
/// tools.
pub(crate) static FAILED_RELAUNCHES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process is answered the plan in
/// effect's tools when it asks for a plan change's, so its next request offers the tools
/// it had. A process started afterwards is answered the change's.
pub(crate) static STALE_LISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose run selection file the host leaves as it is
/// when a prompt goes out, as if writing it failed, so the mod's hook can't read the run's
/// selection. The host still records the selection the gateway checks requests against.
pub(crate) static UNWRITTEN_SELECTIONS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());
