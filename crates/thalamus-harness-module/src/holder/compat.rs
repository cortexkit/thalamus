//! Whether this build can serve a host an earlier module instance left under its holder
//! (design §2 step 4, with revision 6 rule 4: the check runs before anything changes).
//!
//! A holder outlives the module build that launched it, so each record says what the host
//! and its holder speak: the holder's control protocol, the keeper protocol it speaks with
//! its keeper, every plugin protocol a plugin generation of the host has spoken
//! (`protocols_in_use`), and the digests of the host's launch and plugin. A start adopts the
//! host only if this build serves every one of those protocols, an older one it still
//! supports included, and its own launch and plugin digests for that host are the recorded
//! ones. Otherwise the start refuses before it displaces anything
//! ([`crate::preflight`]), and a holder found skewed only at `hello` stays Unknown and
//! unattached ([`super::client::hello`]).

use super::record::HolderRecord;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// The holders that didn't answer the start's preflight `describe` within its wait
/// ([`crate::preflight`]), each judged from its record instead. The start's adoption then
/// names such a holder Unknown at once rather than waiting the hello bound on it a second
/// time, and asks it again on the re-ask schedule. Each is taken once
/// ([`SilentHolders::take`]), so that re-ask sends a real `hello`. Clones share one set.
#[derive(Clone, Debug, Default)]
pub struct SilentHolders(Arc<Mutex<BTreeSet<String>>>);

impl SilentHolders {
    /// A holder as one process: a record whose holder was replaced is another holder.
    fn key(record: &HolderRecord) -> String {
        let identity = &record.holder.identity;
        format!("{}|{}|{}", record.host_id, identity.pid, identity.start)
    }

    /// `record`'s holder didn't answer the preflight.
    pub fn note(&self, record: &HolderRecord) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(Self::key(record));
    }

    /// Forget every holder noted: a preflight that runs again notes afresh.
    pub fn clear(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// Whether `record`'s holder didn't answer the preflight, forgetting it: only the first
    /// attach after the preflight skips its `hello`.
    pub fn take(&self, record: &HolderRecord) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&Self::key(record))
    }
}

/// The plugin protocols this build serves, oldest supported first. Each names a plugin
/// family and the version its requests carry: the hosted Pi head's attach (`pi-head`,
/// `protocol_version` 4 in `crate::pi_head::open`) and the OpenCode 2 plugin's routes
/// (`opencode2-plugin`, which carries no version yet, so version 1).
pub fn plugin_protocols() -> Vec<String> {
    vec![
        crate::opencode2::plugin_protocol(),
        crate::pi_head::open::plugin_protocol(),
    ]
}

/// The keeper protocols this build serves: a holder of an earlier build keeps speaking its
/// own with the keeper it already runs, so this build adopts it only if it knows that one.
pub const KEEPER_PROTOCOLS: &[&str] = &[super::KEEPER_PROTOCOL];

/// What this build would record for one held host: its launch and plugin digests and the
/// algorithm that computed them.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Digests {
    pub algorithm: String,
    pub launch: String,
    pub plugin: String,
}

/// What this build serves, and the digests it expects per host id.
#[derive(Clone, Debug)]
pub struct Compat {
    pub holder_protocols: BTreeSet<String>,
    pub keeper_protocols: BTreeSet<String>,
    pub plugin_protocols: BTreeSet<String>,
    /// Per host id, the digests this build's configuration gives that host. A host id with
    /// none (its host is no longer configured) is judged on its protocols alone.
    pub digests: BTreeMap<String, Digests>,
    /// The holders the start's preflight found silent, shared with that preflight.
    pub silent: SilentHolders,
}

impl Default for Compat {
    fn default() -> Self {
        Self::this_build()
    }
}

impl Compat {
    /// The protocols this build serves, with no digest expected for any host. The test-only
    /// holder override can name others, so a test can run a build that can't serve what its
    /// holders speak.
    pub fn this_build() -> Self {
        let found = super::overrides::get();
        let set = |overridden: &Option<Vec<String>>, values: &[&str]| -> BTreeSet<String> {
            match overridden {
                Some(values) => values.iter().cloned().collect(),
                None => values.iter().map(|value| (*value).to_owned()).collect(),
            }
        };
        Self {
            holder_protocols: set(&found.serves_holder_protocols, super::HOLDER_PROTOCOLS),
            keeper_protocols: set(&found.serves_keeper_protocols, KEEPER_PROTOCOLS),
            plugin_protocols: found
                .serves_plugin_protocols
                .clone()
                .unwrap_or_else(plugin_protocols)
                .into_iter()
                .collect(),
            digests: BTreeMap::new(),
            silent: SilentHolders::default(),
        }
    }

    /// Everything about `record` this build can't serve, each named for the operator; empty
    /// when this build can adopt the host. A field the record doesn't carry yet (a keeper
    /// not yet recorded) has nothing to judge.
    pub fn problems(&self, record: &HolderRecord) -> Vec<String> {
        let host = &record.host_id;
        let mut problems = Vec::new();
        if !self.holder_protocols.contains(&record.holder.protocol) {
            problems.push(format!(
                "{host}: holder protocol {} isn't served (this build serves {:?})",
                record.holder.protocol, self.holder_protocols
            ));
        }
        if let Some(keeper) = &record.keeper {
            if !self.keeper_protocols.contains(&keeper.protocol) {
                problems.push(format!(
                    "{host}: keeper protocol {} isn't served (this build serves {:?})",
                    keeper.protocol, self.keeper_protocols
                ));
            }
        }
        let unserved: Vec<&String> = record
            .plugin
            .protocols_in_use
            .iter()
            .filter(|protocol| !self.plugin_protocols.contains(*protocol))
            .collect();
        if !unserved.is_empty() {
            problems.push(format!(
                "{host}: plugin protocols {unserved:?} in use aren't served (this build serves {:?})",
                self.plugin_protocols
            ));
        }
        if let Some(expected) = self.digests.get(host) {
            let recorded = Digests {
                algorithm: record.digest_algorithm.clone().unwrap_or_default(),
                launch: record.launch_digest.clone(),
                plugin: record.plugin.digest.clone(),
            };
            if recorded.algorithm != expected.algorithm {
                problems.push(format!(
                    "{host}: digest algorithm {:?} differs from this build's {:?}",
                    recorded.algorithm, expected.algorithm
                ));
            } else {
                if recorded.launch != expected.launch {
                    problems.push(format!(
                        "{host}: launch digest {} differs from this build's {}",
                        recorded.launch, expected.launch
                    ));
                }
                if recorded.plugin != expected.plugin {
                    problems.push(format!(
                        "{host}: plugin digest {} differs from this build's {}",
                        recorded.plugin, expected.plugin
                    ));
                }
            }
        }
        problems
    }

    /// [`Self::problems`] as one result, for a check that needs only a verdict.
    pub fn check(&self, record: &HolderRecord) -> Result<(), String> {
        let problems = self.problems(record);
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("; "))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::holder::record::{HolderEntry, KeeperEntry, PluginEntry, RECORD_VERSION};
    use thalamus_harness::process_identity::ProcessIdentity;

    fn record() -> HolderRecord {
        let identity = ProcessIdentity {
            pid: 4242,
            start: "boot:1".into(),
            group: 4242,
            uid: 0,
        };
        HolderRecord {
            version: RECORD_VERSION,
            host_id: "opencode2".into(),
            holder: HolderEntry {
                identity: identity.clone(),
                exe_digest: String::new(),
                protocol: crate::holder::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: Some(KeeperEntry {
                identity,
                protocol: crate::holder::KEEPER_PROTOCOL.into(),
            }),
            host: None,
            control_endpoint: "127.0.0.1:1".into(),
            launch_digest: "sha256:launch".into(),
            digest_algorithm: Some("algorithm/1".into()),
            plugin: PluginEntry {
                path: None,
                digest: "sha256:plugin".into(),
                protocols_in_use: ["pi-head/4".to_owned()].into(),
            },
            highest_generation: 0,
            instance: None,
            pi: None,
            pin: "/pin".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        }
    }

    /// Protocols are compatible when this build serves each one in use, an older one it
    /// still supports included; equality isn't required.
    #[test]
    fn a_build_serving_every_protocol_in_use_adopts_an_older_one_too() {
        let mut compat = Compat::this_build();
        compat.plugin_protocols.insert("pi-head/5".into());
        compat.holder_protocols.insert("thalamus-holder/2".into());
        compat
            .keeper_protocols
            .insert("thalamus-host-supervisor/4".into());
        assert_eq!(compat.problems(&record()), Vec::<String>::new());
    }

    /// Each protocol the record names is checked on its own: an unserved holder, keeper or
    /// plugin protocol is named.
    #[test]
    fn each_unserved_protocol_is_named() {
        let mut holder = record();
        holder.holder.protocol = "thalamus-holder/9".into();
        assert!(Compat::this_build().problems(&holder)[0].contains("holder protocol"));
        let mut keeper = record();
        keeper.keeper.as_mut().unwrap().protocol = "thalamus-host-supervisor/9".into();
        assert!(Compat::this_build().problems(&keeper)[0].contains("keeper protocol"));
        let mut plugin = record();
        plugin.plugin.protocols_in_use.insert("pi-head/9".into());
        assert!(Compat::this_build().problems(&plugin)[0].contains("pi-head/9"));
    }

    /// Digests and their algorithm must equal what this build gives the host.
    #[test]
    fn digests_and_their_algorithm_must_be_equal() {
        let expected = Digests {
            algorithm: "algorithm/1".into(),
            launch: "sha256:launch".into(),
            plugin: "sha256:plugin".into(),
        };
        let mut compat = Compat::this_build();
        compat.digests.insert("opencode2".into(), expected.clone());
        assert!(compat.problems(&record()).is_empty());
        for (field, change) in [
            (
                "launch digest",
                Box::new(|r: &mut HolderRecord| r.launch_digest = "sha256:other".into())
                    as Box<dyn Fn(&mut HolderRecord)>,
            ),
            (
                "plugin digest",
                Box::new(|r: &mut HolderRecord| r.plugin.digest = "sha256:other".into()),
            ),
            (
                "digest algorithm",
                Box::new(|r: &mut HolderRecord| r.digest_algorithm = Some("algorithm/2".into())),
            ),
        ] {
            let mut changed = record();
            change(&mut changed);
            let problems = compat.problems(&changed);
            assert!(
                problems.len() == 1 && problems[0].contains(field),
                "{field}: {problems:?}"
            );
        }
    }
}
