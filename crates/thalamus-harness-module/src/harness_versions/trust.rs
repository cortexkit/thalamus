//! Who may sign the version list.

use std::path::Path;
use std::time::Duration;

use cortexkit_trust::{
    FileStore, KeyListStore, Loaded, StoreError, TrustRoot, VerifiedKeyList, VerifyingKey,
};

/// The key that signs `harness-versions/v1`, and nothing else.
const BUILT_IN_KEY_ID: &str = "63fbdbd2c7719ee6";
const BUILT_IN_KEY: [u8; 32] = [
    0x9c, 0x4a, 0x42, 0x5c, 0x40, 0xf1, 0x94, 0x43, 0xae, 0xac, 0x41, 0x04, 0xdb, 0xbf, 0xdf, 0xfe,
    0x92, 0x2c, 0x82, 0x64, 0x8a, 0x08, 0xab, 0xc6, 0xc3, 0x23, 0x60, 0xa6, 0x48, 0x92, 0x85, 0x44,
];

/// The key that signs the fleet's list of keys, and its name.
const FLEET_ROOT_ID: &str = "fleet-root-1";
const FLEET_ROOT: [u8; 32] = [
    0xb5, 0x5b, 0xb5, 0x10, 0xe0, 0xe1, 0xb5, 0x1d, 0xd5, 0xd2, 0x8d, 0x1e, 0x0d, 0x9b, 0x27, 0x70,
    0xd5, 0x9b, 0x35, 0xda, 0xea, 0x64, 0x1f, 0xb5, 0x2e, 0x3c, 0xd9, 0x0c, 0xb3, 0x97, 0x42, 0xdb,
];

/// How long to wait for a program that is just storing a newer list of keys.
const STORE_WAIT: Duration = Duration::from_secs(2);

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
    /// Once any program on this computer has accepted a list of keys, only that list counts,
    /// and nobody is trusted while it can't be read: a withdrawn key must not come back because
    /// somebody holds the list back. This module fetches and stores no such list itself.
    pub fn of_this_build(root: &Path) -> Option<Self> {
        let root_key = TrustRoot {
            key_id: FLEET_ROOT_ID.into(),
            public_key: VerifyingKey::from_bytes(&FLEET_ROOT).ok()?,
        };
        Self::of_computer(root, root_key)
    }

    fn of_computer(root: &Path, root_key: TrustRoot) -> Option<Self> {
        // Only a clear "there is none" counts: a folder that can't be looked at may be there.
        // Each level is looked at by itself, because Windows also says "not found" for a path
        // through something that is no folder.
        let data = root.parent()?;
        let mut at = data.to_owned();
        for level in ["trust", &root_key.key_id] {
            at.push(level);
            match std::fs::symlink_metadata(&at) {
                Ok(found) if found.is_dir() => {}
                Err(why) if why.kind() == std::io::ErrorKind::NotFound => {
                    return Some(Self::BuiltIn)
                }
                _ => return None,
            }
        }
        match stored_keys(data, root_key) {
            Ok(keys) => Some(Self::Fleet(Box::new(keys))),
            Err(why) => {
                tracing::warn!(%why, "the list of CortexKit's keys can't be read, so nobody may sign the harness version list");
                None
            }
        }
    }
}

/// The list that a program on this computer accepted last. A folder without a list is an error:
/// either it was deleted there, or the first one is being written at this moment.
fn stored_keys(data: &Path, root_key: TrustRoot) -> Result<VerifiedKeyList, String> {
    let read = || -> Result<Loaded, StoreError> {
        FileStore::new(data, root_key.clone(), STORE_WAIT)?.load()
    };
    match read().map_err(|why| why.to_string())? {
        Loaded::Empty => Err("its folder holds none".into()),
        Loaded::Record(bytes) => {
            cortexkit_trust::verify(&bytes, &root_key).map_err(|why| why.to_string())
        }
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
    fn a_new_computer_takes_the_published_list_until_it_is_too_old() {
        let (_folder, root) = root();
        let trust = Trust::of_this_build(&root);
        let now = at("2026-12-24T12:00:00Z");
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        assert_eq!(list.accept(PUBLISHED, trust.as_ref(), now).unwrap(), 1);
        let default = list.eligible_default(Harness::ClaudeCode, "linux-x64", trust.as_ref(), now);
        assert_eq!(default.unwrap().version, "2.1.353");
        assert_eq!(
            list.label(Harness::ClaudeCode, "2.1.352", trust.as_ref()),
            Label::Verified
        );
        // The list says itself until when it is offered, and the built-in key changes nothing
        // there.
        let ended = at("2027-04-02T15:51:28Z");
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

    /// The first list of keys that CortexKit's root signed.
    const FIRST_KEYS: &[u8] = include_bytes!("../../tests/fixtures/fleet-keys/list-1.json");

    /// Store a list of keys as the program that fetches it does.
    fn store(data: &Path, root_key: TrustRoot, bytes: &[u8]) {
        let store = FileStore::new(data, root_key.clone(), STORE_WAIT).unwrap();
        let mut state = cortexkit_trust::KeyListState::open(root_key, store, &[]).unwrap();
        state.accept(bytes).unwrap();
    }

    fn fleet_root() -> TrustRoot {
        TrustRoot {
            key_id: FLEET_ROOT_ID.into(),
            public_key: VerifyingKey::from_bytes(&FLEET_ROOT).unwrap(),
        }
    }

    /// The day a computer gets its first list of keys changes nothing for the version list.
    #[test]
    fn the_first_list_of_keys_names_the_built_in_one() {
        let (folder, root) = root();
        let now = at("2026-12-24T12:00:00Z");
        let mut list = ListState::open(&root, Trust::of_this_build(&root).as_ref(), now, None);
        list.accept(PUBLISHED, Trust::of_this_build(&root).as_ref(), now)
            .unwrap();
        store(folder.path(), fleet_root(), FIRST_KEYS);
        let trust = Trust::of_this_build(&root);
        assert!(matches!(&trust, Some(Trust::Fleet(keys)) if keys.seq() == 1));
        let default = list.eligible_default(Harness::ClaudeCode, "linux-x64", trust.as_ref(), now);
        assert_eq!(default.unwrap().version, "2.1.353");
        let mut anew = ListState::open(&root, trust.as_ref(), now, None);
        assert_eq!(anew.accept(PUBLISHED, trust.as_ref(), now).unwrap(), 1);
    }

    /// A stored list that names another signer ends the built-in one.
    #[test]
    fn a_stored_list_of_keys_decides_who_signs() {
        let (folder, root) = root();
        let (root_key, keys) = list_tests::signed_keys("harness-versions", "active", None);
        store(folder.path(), root_key.clone(), &keys);
        let trust = Trust::of_computer(&root, root_key);
        let now = list_tests::now();
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        list.accept(list_tests::BUNDLE, trust.as_ref(), now)
            .unwrap();
        let why = list.accept(PUBLISHED, trust.as_ref(), at("2026-12-24T12:00:00Z"));
        assert!(why.unwrap_err().to_string().contains("not authorized"));
    }

    /// Once a program here has accepted the fleet's keys, the built-in one never counts again:
    /// not when their folder is empty, not when the list is damaged, and not when the folder
    /// can't be looked at.
    #[test]
    fn the_fleets_keys_end_the_built_in_one_for_good() {
        let (folder, root) = root();
        let now = at("2026-12-24T12:00:00Z");
        let trust = Trust::of_this_build(&root);
        let mut list = ListState::open(&root, trust.as_ref(), now, None);
        list.accept(PUBLISHED, trust.as_ref(), now).unwrap();
        let kept = folder.path().join("trust").join(FLEET_ROOT_ID);
        store(folder.path(), fleet_root(), FIRST_KEYS);
        std::fs::write(kept.join("keys.json"), "{}").unwrap();
        assert!(Trust::of_this_build(&root).is_none());
        std::fs::remove_dir_all(&kept).unwrap();
        std::fs::create_dir_all(&kept).unwrap();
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
