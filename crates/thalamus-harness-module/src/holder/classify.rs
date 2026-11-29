//! How a module start judges a host an earlier instance left under its holder (design §2
//! step 3; revision 6 rules 1 and 3).
//!
//! - **Live:** the holder answers `hello` at this instance's generation, and the keeper and
//!   host it records run with their full recorded identities.
//! - **Gone:** every process the record names is proven gone by pid and start time. A
//!   record written in stages is judged in launch order ([`record::absence`]): a keeper or
//!   host it doesn't name was never launched, once every process recorded before it is
//!   proven gone. The runs on that host end by the reason the holder recorded.
//! - **Unknown:** anything else: degraded by name, no second host, no signal, its runs
//!   open. That includes a holder that doesn't answer within the hello wait (paused or
//!   unreachable), a record that can't be read, an identity that can't be read, and a host
//!   proven gone while its holder lives and reports no end.
//!
//! A holder that answers and reports its host's end, kept while no instance was attached,
//! is [`Classification::Ended`]: the runs end through that `exit` notice.
use super::{
    attached::{Attached, End, PluginAnswerer},
    protocol::ExitNotice,
    record::{self, Absence, HolderRecord},
};
use std::path::Path;
use std::time::Duration;
use thalamus_harness::process_identity::{read_identity, ProcessIdentity};

/// What a start found for one host id.
pub(crate) enum Classification {
    /// No holder record: no earlier instance left this host.
    Absent,
    /// Every process the record names is proven gone.
    Gone(HolderRecord),
    /// Attached at this instance's generation, the keeper and host running as recorded.
    Live(Attached),
    /// Attached, and the holder reported its host's end.
    Ended(Attached, ExitNotice),
    /// Anything else, and why: degraded by name, no second host, no signal.
    Unknown(String),
}

impl std::fmt::Debug for Classification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Absent => f.write_str("Absent"),
            Self::Gone(found) => write!(f, "Gone({:?})", found.exit_reason),
            Self::Live(attached) => write!(f, "Live(g{})", attached.generation),
            Self::Ended(_, notice) => write!(f, "Ended({})", notice.reason.as_str()),
            Self::Unknown(why) => write!(f, "Unknown({why})"),
        }
    }
}

/// Whether `recorded` runs now with the same pid, start time, group and owner.
/// An identity that can't be read is not running as far as this knows, and not gone.
pub(crate) fn running(recorded: &ProcessIdentity) -> Result<bool, String> {
    match read_identity(recorded.pid) {
        Ok(Some(now)) => Ok(now == *recorded),
        Ok(None) => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

/// Classify the host whose holder record is at `path`, reading its secret from Claustrum and attaching as
/// this instance at `generation` when the holder answers within `wait` and its record
/// passes `compat`. Events go to `events` and plugin requests to `plugin`, as for
/// [`Attached::attach`].
pub(crate) async fn classify(
    secrets: &crate::module_secrets::Secrets,
    path: &Path,
    generation: u64,
    wait: Duration,
    events: impl Into<super::attached::EventSink>,
    plugin: Option<PluginAnswerer>,
    compat: &super::compat::Compat,
) -> Classification {
    match record::read_record(path) {
        Ok(Some(found)) => {
            classify_found(secrets, found, generation, wait, events, plugin, compat).await
        }
        Ok(None) => Classification::Absent,
        Err(error) => Classification::Unknown(format!("its holder record can't be read: {error}")),
    }
}

/// [`classify`] for the holder record `found`, already read.
pub(crate) async fn classify_found(
    secrets: &crate::module_secrets::Secrets,
    found: HolderRecord,
    generation: u64,
    wait: Duration,
    events: impl Into<super::attached::EventSink>,
    plugin: Option<PluginAnswerer>,
    compat: &super::compat::Compat,
) -> Classification {
    let present = match record::absence(&found) {
        Absence::Gone => {
            if secrets.delete_holder(&found.host_id).await.is_err() {
                return Classification::Unknown(
                    "its secret could not be deleted from claustrum".into(),
                );
            }
            return Classification::Gone(found);
        }
        Absence::NotProven(present) => present,
    };
    let attached =
        match Attached::attach(secrets, &found, generation, wait, events, plugin, compat).await {
            Ok(attached) => attached,
            Err(why) => {
                return Classification::Unknown(format!(
                    "its holder ({} not proven gone) didn't answer: {why}",
                    present.join(", ")
                ))
            }
        };
    // A holder keeps its host's end while no instance is attached and reports it first.
    if let Some(End::Exit(notice)) = attached.end(Duration::from_millis(100)).await {
        return Classification::Ended(attached, notice);
    }
    let record = attached.record.clone();
    let roles = [
        (
            "keeper",
            record.keeper.as_ref().map(|keeper| &keeper.identity),
        ),
        ("host", record.host.as_ref().map(|host| &host.identity)),
    ];
    for (role, identity) in roles {
        let Some(identity) = identity else {
            return Classification::Unknown(format!("its holder hasn't recorded its {role} yet"));
        };
        match running(identity) {
            Ok(true) => {}
            Ok(false) => {
                if role == "host" {
                    secrets.revoke_relay(&record.host_id);
                }
                // The keeper reaps the host and tells the holder, whose `exit` follows: a
                // host proven gone with no end reported within the wait is Unknown.
                return match attached.end(wait).await {
                    Some(End::Exit(notice)) => Classification::Ended(attached, notice),
                    _ => Classification::Unknown(format!(
                        "its {role} {} is gone and its holder reports no end",
                        identity.pid
                    )),
                };
            }
            Err(error) => {
                return Classification::Unknown(format!(
                    "its {role} {}'s identity can't be read: {error}",
                    identity.pid
                ))
            }
        }
    }
    Classification::Live(attached)
}

/// How long a lost holder's host may take to be proven gone: the keeper acts on its
/// holder's death within the notice margin, sends SIGTERM to the host, SIGKILL once its
/// grace has passed, and the host is proven gone within the reap margin after that.
pub(crate) const HOLDER_LOSS_BOUND: Duration = Duration::from_millis(
    (thalamus_host_supervisor::NOTICE_MARGIN.as_millis()
        + thalamus_host_supervisor::KEEPER_GRACE.as_millis()
        + thalamus_host_supervisor::REAP_MARGIN.as_millis()) as u64,
);

/// Whether the holder `found` names is lost and its host with it: the holder's recorded
/// pid and start time are proven gone, and, within `within`, the host's are too (its keeper
/// stops the host when the holder dies). `None` while the holder isn't proven gone: its
/// link broke, but it may answer again.
///
/// A holder that dies closes its link while its process is still being torn down, a moment
/// before it reads as gone. So a link that broke is given the reap margin (at most
/// `within`) for its holder to be proven gone before the holder counts as still there.
pub(crate) async fn holder_lost(found: &HolderRecord, within: Duration) -> Option<bool> {
    use thalamus_harness::process_identity::proven_gone;
    let start = tokio::time::Instant::now();
    let holder_by = start + within.min(thalamus_host_supervisor::REAP_MARGIN);
    while !proven_gone(&found.holder.identity) {
        if tokio::time::Instant::now() >= holder_by {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let deadline = start + within;
    loop {
        let host_gone = found
            .host
            .as_ref()
            .is_none_or(|host| proven_gone(&host.identity));
        if host_gone {
            return Some(true);
        }
        if tokio::time::Instant::now() >= deadline {
            return Some(false);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::holder::record::{HolderEntry, PluginEntry, RECORD_VERSION};

    #[test]
    fn adoption_requires_every_process_identity_field() {
        let identity = read_identity(std::process::id()).unwrap().unwrap();
        assert!(running(&identity).unwrap());
        let mut wrong = identity;
        wrong.group = wrong.group.wrapping_add(1);
        assert!(
            !running(&wrong).unwrap(),
            "start time alone is not a process identity"
        );
    }

    /// A record of a holder whose process is `holder`, with no host recorded.
    fn record_of(holder: ProcessIdentity) -> HolderRecord {
        HolderRecord {
            version: RECORD_VERSION,
            host_id: "pi-head-demo".into(),
            holder: HolderEntry {
                identity: holder,
                exe_digest: "sha256:aa".into(),
                protocol: crate::holder::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: None,
            host: None,
            control_endpoint: "127.0.0.1:1".into(),
            launch_digest: String::new(),
            digest_algorithm: None,
            relay_provisioned: false,
            plugin: PluginEntry::default(),
            highest_generation: 0,
            instance: None,
            pi: None,
            pin: "/proc/self/exe".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        }
    }

    fn sleeper() -> (std::process::Child, ProcessIdentity) {
        let child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let identity = read_identity(child.id()).unwrap().unwrap();
        (child, identity)
    }

    /// A holder's link breaks as it dies, a moment before its process reads as gone: a
    /// loss noticed in that moment is still the holder's loss. A holder that stays alive
    /// past the reap margin isn't lost.
    #[tokio::test]
    async fn a_holder_proven_gone_just_after_its_link_broke_is_lost() {
        let (mut dying, identity) = sleeper();
        let killer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            dying.kill().unwrap();
            dying.wait().unwrap();
        });
        assert_eq!(
            holder_lost(&record_of(identity), HOLDER_LOSS_BOUND).await,
            Some(true),
            "a holder proven gone just after its link broke wasn't counted lost"
        );
        killer.join().unwrap();

        let (mut alive, identity) = sleeper();
        assert_eq!(
            holder_lost(&record_of(identity), HOLDER_LOSS_BOUND).await,
            None
        );
        alive.kill().unwrap();
        alive.wait().unwrap();
    }
}
