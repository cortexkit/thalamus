//! Who may sign the version list.

use std::path::Path;

use cortexkit_trust::{VerifiedKeyList, VerifyingKey};

/// The key that signs `harness-versions/v1`, and nothing else.
const BUILT_IN_KEY_ID: &str = "63fbdbd2c7719ee6";
const BUILT_IN_KEY: [u8; 32] = [
    0x9c, 0x4a, 0x42, 0x5c, 0x40, 0xf1, 0x94, 0x43, 0xae, 0xac, 0x41, 0x04, 0xdb, 0xbf, 0xdf, 0xfe,
    0x92, 0x2c, 0x82, 0x64, 0x8a, 0x08, 0xab, 0xc6, 0xc3, 0x23, 0x60, 0xa6, 0x48, 0x92, 0x85, 0x44,
];

/// The folder in the CortexKit data folder in which programs keep the fleet's signed list of
/// keys, once this computer has one (`cortexkit_trust::FileStore`).
const FLEET_KEYS: &str = "trust/fleet-root-1";

/// What a signer of the version list is checked against.
pub enum Trust {
    /// The fleet's signed list of keys.
    Fleet(Box<VerifiedKeyList>),
    /// The one key in this build, for as long as the fleet has no such list.
    BuiltIn,
}

impl Trust {
    /// What this build may check a list with now. `root` is the module's data folder, inside
    /// CortexKit's.
    ///
    /// Once any program on this computer has accepted a list of keys, the built-in key counts
    /// for nothing, whatever becomes of that list: a withdrawn key must not come back because
    /// somebody holds the list back. This build can't read such a list yet, so it then trusts
    /// nobody.
    pub fn of_this_build(root: &Path) -> Option<Self> {
        // Only a clear "there is none" counts: a folder that can't be looked at may be there.
        // Each level is looked at by itself, because Windows also says "not found" for a path
        // through something that is no folder.
        let mut at = root.parent()?.to_owned();
        for level in Path::new(FLEET_KEYS) {
            at.push(level);
            match std::fs::symlink_metadata(&at) {
                Ok(found) if found.is_dir() => {}
                Err(why) if why.kind() == std::io::ErrorKind::NotFound => {
                    return Some(Self::BuiltIn)
                }
                _ => return None,
            }
        }
        None
    }
}

pub(super) fn built_in(key_id: &str) -> Result<VerifyingKey, String> {
    if !key_id.eq_ignore_ascii_case(BUILT_IN_KEY_ID) {
        return Err("list signing key is not the one this build knows".into());
    }
    VerifyingKey::from_bytes(&BUILT_IN_KEY)
        .map_err(|why| format!("the built-in list signing key is invalid: {why}"))
}

#[cfg(test)]
mod tests {
    use super::super::{list_tests, Harness, Label, ListState};
    use super::*;
    use jiff::Timestamp;

    /// The first list that models.cortexkit.io served, as it was signed.
    const PUBLISHED: &[u8] =
        include_bytes!("../../tests/fixtures/harness-versions/published-seq-1.json");

    fn at(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    /// The module's data folder in an empty CortexKit data folder.
    fn root() -> (tempfile::TempDir, std::path::PathBuf) {
        let folder = list_tests::data_dir();
        let root = folder.path().join("thalamus-harness");
        std::fs::create_dir(&root).unwrap();
        (folder, root)
    }

    #[test]
    fn a_new_computer_takes_the_published_list_until_it_ends() {
        let (_folder, root) = root();
        let trust = Trust::of_this_build(&root);
        let now = at("2026-12-24T12:00:00Z");
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        assert_eq!(list.accept(PUBLISHED, trust.as_ref(), now).unwrap(), 1);
        let default = list.eligible_default(Harness::ClaudeCode, "linux-x64", trust.as_ref(), now);
        assert_eq!(default.unwrap().version, "2.1.353");
        assert_eq!(
            list.label(Harness::ClaudeCode, "2.1.352", trust.as_ref(), now),
            Label::Verified
        );
        // The list says itself until when it counts, and the built-in key changes nothing there.
        let ended = at("2027-01-02T15:51:28Z");
        assert!(list
            .eligible_default(Harness::ClaudeCode, "linux-x64", trust.as_ref(), ended)
            .is_err());
    }

    #[test]
    fn the_built_in_key_is_no_other_signer() {
        let (_folder, root) = root();
        let trust = Trust::of_this_build(&root);
        let now = list_tests::now();
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        let why = list.accept(list_tests::BUNDLE, trust.as_ref(), now);
        assert!(why.unwrap_err().to_string().contains("not the one"));
        // Another document under the right key's name.
        let mut forged: serde_json::Value = serde_json::from_slice(PUBLISHED).unwrap();
        let text = forged["document"]
            .as_str()
            .unwrap()
            .replace("2.1.353", "2.1.354");
        forged["document"] = text.into();
        let forged = serde_json::to_vec(&forged).unwrap();
        let now = at("2026-12-24T12:00:00Z");
        let why = list.accept(&forged, trust.as_ref(), now).unwrap_err();
        assert!(why.to_string().contains("invalid list signature"), "{why}");
    }

    /// Once a program here has accepted the fleet's keys, the built-in one never counts again:
    /// not when their folder is empty, and not when it can't be looked at.
    #[test]
    fn the_fleets_keys_end_the_built_in_one_for_good() {
        let (folder, root) = root();
        let now = at("2026-12-24T12:00:00Z");
        let trust = Trust::of_this_build(&root);
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        list.accept(PUBLISHED, trust.as_ref(), now).unwrap();
        std::fs::create_dir_all(folder.path().join(FLEET_KEYS)).unwrap();
        let trust = Trust::of_this_build(&root);
        assert!(trust.is_none());
        assert!(list
            .eligible_default(Harness::ClaudeCode, "linux-x64", trust.as_ref(), now)
            .is_err());
        std::fs::remove_dir_all(folder.path().join("trust")).unwrap();
        std::fs::write(folder.path().join("trust"), "").unwrap();
        assert!(Trust::of_this_build(&root).is_none());
    }
}
