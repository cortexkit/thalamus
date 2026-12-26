use std::{
    fs,
    path::{Path, PathBuf},
};

use super::*;

const CC: Harness = Harness::ClaudeCode;
const ENTRY: &str = "package/claude";

struct Rig {
    _temp: tempfile::TempDir,
    root: PathBuf,
    store: InstallStore,
}

impl Rig {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir(root.join("hosts")).unwrap();
        fs::write(root.join("hosts/launch-record"), b"unrelated host identity").unwrap();
        let store = InstallStore::new(root.clone());
        Self {
            _temp: temp,
            root,
            store,
        }
    }

    fn folder(&self, name: &str) -> PathBuf {
        self.root.join("harnesses/claude-code").join(name)
    }
    fn read(&self) -> State {
        self.store.layout(CC).read().unwrap()
    }

    fn prepare(&self, version: &str) -> (InstallJob, PathBuf) {
        let mut job = self.store.begin(CC, target(version)).unwrap();
        assert!(job.existing().unwrap().is_none());
        let stage = job.create_stage().unwrap().to_path_buf();
        copy_files(&stage);
        assert_eq!(job.staged_entry().unwrap(), stage.join(ENTRY));
        (job, stage)
    }

    fn place(&self, version: &str) -> InstallJob {
        let (mut job, _) = self.prepare(version);
        job.record_placement(|| Ok(target(version))).unwrap();
        job.publish_placement().unwrap();
        job
    }

    fn install(&self, version: &str, outgoing: OutgoingSelection<'_>) {
        self.place(version)
            .commit(version, outgoing, || Ok(target(version)))
            .unwrap();
    }

    fn restart(&self) -> InstallStore {
        InstallStore::new(self.root.clone())
    }

    fn selected(&self, expect: &str) {
        let copy = self
            .store
            .selected(CC, SelectionMode::Status)
            .unwrap()
            .unwrap();
        assert_eq!(copy.version, expect);
        assert_eq!(copy.entry, Path::new(ENTRY));
        assert!(copy.guard.is_none());
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            assert_eq!(
                fs::read(self.root.join("hosts/launch-record")).unwrap(),
                b"unrelated host identity"
            );
        }
    }
}

fn copy_files(folder: &Path) {
    fs::create_dir_all(folder.join("package")).unwrap();
    fs::write(folder.join(ENTRY), b"synthetic executable bytes").unwrap();
    fs::write(folder.join("package/license"), b"license").unwrap();
}

fn target(version: &str) -> InstallTarget {
    target_with_digest(version, "de")
}

fn target_with_digest(version: &str, digest_pair: &str) -> InstallTarget {
    InstallTarget::from(&crate::harness_versions::EligibleDefault {
        version,
        artifact: &Artifact {
            url: "http://127.0.0.1/synthetic".into(),
            kind: "tgz".into(),
            entry: ENTRY.into(),
            sha256: digest_pair.repeat(32),
            bytes: None,
        },
        sign_ins: None,
    })
}

fn refuse<T>(result: Result<T>, code: &str) {
    let Err(error) = result else {
        panic!("expected {code}, operation succeeded")
    };
    assert_eq!(error.code(), code, "{error}");
}

#[test]
fn install_state_status_does_not_discard_an_active_prerename_record() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    let (mut job, stage) = rig.prepare("2");
    job.record_placement(|| Ok(target("2"))).unwrap();

    let reader = rig.store.clone();
    let path = rig.folder(".install-state.json");
    let old = fs::read(&path).unwrap();
    std::thread::spawn(move || {
        assert_eq!(
            reader
                .selected(CC, SelectionMode::Status)
                .unwrap()
                .unwrap()
                .version,
            "1"
        );
        refuse(reader.recover(CC), "busy");
        refuse(reader.remove(CC), "busy");
    })
    .join()
    .unwrap();
    assert_eq!(fs::read(path).unwrap(), old);
    assert!(stage.exists());
    assert!(!rig.folder("2").exists());

    job.simulate_stop();
    let restarted = rig.restart();
    restarted.recover(CC).unwrap();
    assert!(!stage.exists());
    assert!(!rig.read().versions.contains_key("2"));
    assert!(restarted
        .begin(CC, target("2"))
        .unwrap()
        .existing()
        .unwrap()
        .is_none());
    rig.selected("1");
}

#[test]
fn install_state_placed_version_survives_restart_until_superseded_or_reselected() {
    let mut rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    rig.place("3").simulate_stop();
    rig.place("4").simulate_stop();
    rig.store = rig.restart();
    rig.store.recover(CC).unwrap();
    assert!(rig.folder("3").exists() && rig.folder("4").exists());
    assert_eq!(rig.read().versions["3"].phase, Phase::Placed);
    rig.selected("2");

    let pending = rig.read().versions["3"].directory;
    let pin = rig.store.pin_carried(CC, "3", pending).unwrap();
    let mut job = rig.store.begin(CC, target("4")).unwrap();
    assert_eq!(job.existing().unwrap(), Some(rig.folder("4").join(ENTRY)));
    job.commit("4", OutgoingSelection::Usable("2"), || Ok(target("4")))
        .unwrap();
    drop(job);
    assert_eq!(rig.read().versions["3"].phase, Phase::Retired);
    assert!(rig.folder("3").exists());
    drop(pin);
    rig.restart().recover(CC).unwrap();
    rig.selected("4");
    assert_eq!(rig.read().rollback.as_deref(), Some("2"));
    assert!(!rig.folder("3").exists() && !rig.folder("1").exists());
    assert!(rig.folder("2").exists());
}

#[test]
fn install_state_remove_deletes_a_placed_version_left_by_a_stop() {
    let mut rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.place("2").simulate_stop();
    rig.store = rig.restart();
    rig.store.recover(CC).unwrap();
    assert_eq!(rig.read().versions["2"].phase, Phase::Placed);
    assert!(rig.folder("2").exists());
    rig.store.remove(CC).unwrap();
    assert!(!rig.folder("2").exists() && !rig.folder("1").exists());
    assert!(rig.read().versions.is_empty());
}

#[test]
fn install_state_prerename_foreign_directory_is_never_replaced_or_adopted() {
    for (with_files, interrupted) in [(true, false), (false, false), (true, true), (false, true)] {
        let rig = Rig::new();
        rig.install("1", OutgoingSelection::None);
        let (mut job, stage) = rig.prepare("2");
        job.record_placement(|| Ok(target("2"))).unwrap();
        let foreign = rig.folder("2");
        if with_files {
            copy_files(&foreign);
        } else {
            fs::create_dir(&foreign).unwrap();
        }
        if interrupted {
            job.simulate_stop();
            rig.restart().recover(CC).unwrap();
        } else {
            refuse(job.publish_placement(), "conflict");
            job.abort().unwrap();
        }
        assert!(!stage.exists());
        assert!(!rig.read().versions.contains_key("2"));
        rig.selected("1");
        refuse(
            rig.store.begin(CC, target("2")).unwrap().existing(),
            "conflict",
        );
        rig.store.remove(CC).unwrap();
        assert!(foreign.is_dir());
        assert_eq!(foreign.join(ENTRY).exists(), with_files);
    }
}

#[test]
fn install_state_final_check_failure_leaves_foreign_replacement_even_with_matching_files() {
    for replaced in [false, true] {
        let rig = Rig::new();
        rig.install("1", OutgoingSelection::None);
        let mut job = rig.place("2");
        let path = rig.folder("2");
        refuse(
            job.commit("2", OutgoingSelection::Usable("1"), || {
                if replaced {
                    fs::rename(&path, rig.folder("external-move")).unwrap();
                    copy_files(&path);
                }
                Err(InstallError::new(ErrorCode::InstallFailed, "list expired"))
            }),
            "install_failed",
        );
        job.abort().unwrap();
        rig.selected("1");
        assert!(!rig.read().versions.contains_key("2"));
        assert_eq!(path.join(ENTRY).exists(), replaced);
        if replaced {
            assert_eq!(
                fs::read(path.join(ENTRY)).unwrap(),
                b"synthetic executable bytes"
            );
        }
    }
}

#[test]
fn install_state_selected_folder_with_wrong_directory_or_inventory_never_falls_back() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    let selected = rig.folder("2");
    fs::write(selected.join("package/license"), b"modded!").unwrap();
    refuse(
        rig.restart().selected(CC, SelectionMode::Launch),
        "conflict",
    );
    refuse(
        rig.store.begin(CC, target("2")).unwrap().existing(),
        "conflict",
    );
    fs::write(selected.join("package/license"), b"license").unwrap();
    fs::write(
        selected.join("package/unrecorded"),
        b"unexpected regular file",
    )
    .unwrap();
    refuse(rig.store.selected(CC, SelectionMode::Status), "conflict");
    fs::remove_file(selected.join("package/unrecorded")).unwrap();
    rig.selected("2");

    fs::rename(&selected, rig.folder("external-move")).unwrap();
    refuse(rig.store.selected(CC, SelectionMode::Launch), "conflict");
    copy_files(&selected);
    fs::write(selected.join("package/license"), b"another").unwrap();
    refuse(rig.store.selected(CC, SelectionMode::Launch), "conflict");
    let state = rig.read();
    assert_eq!(state.selected.as_deref(), Some("2"));
    assert_eq!(state.rollback.as_deref(), Some("1"));
    rig.store.remove(CC).unwrap();
    assert!(!rig.folder("1").exists());
    assert!(selected.join(ENTRY).exists());
    rig.store.remove(CC).unwrap();
    assert!(selected.join(ENTRY).exists());
}

#[test]
fn install_state_restored_folder_is_still_ours_only_with_its_exact_files() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    // A restore writes the same files into new directories.
    for version in ["1", "2"] {
        fs::rename(rig.folder(version), rig.root.join(version)).unwrap();
        copy_files(&rig.folder(version));
    }
    let before = rig.read().versions["2"].directory;
    let store = rig.restart();
    store.recover(CC).unwrap();
    drop(store.selected(CC, SelectionMode::Launch).unwrap().unwrap());

    let mut job = store.begin(CC, target("2")).unwrap();
    assert!(job.existing().unwrap().is_some());
    job.commit("2", OutgoingSelection::Usable("2"), || Ok(target("2")))
        .unwrap();
    drop(job);
    assert_ne!(rig.read().versions["2"].directory, before);

    fs::write(rig.folder("1").join("package/license"), b"another").unwrap();
    store.remove(CC).unwrap();
    assert!(!rig.folder("2").exists());
    assert!(rig.folder("1").join(ENTRY).exists());
}

/// What can't be compared with its record may be ours: the record stays, so that a later removal
/// finds the folder, and the folder stays too.
#[cfg(unix)]
#[test]
fn install_state_keeps_the_record_of_a_restored_folder_that_cant_be_compared() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    fs::rename(rig.folder("1"), rig.root.join("1")).unwrap();
    copy_files(&rig.folder("1"));
    let odd = rig.folder("1").join("package/odd");
    std::os::unix::fs::symlink("license", &odd).unwrap();
    let store = rig.restart();
    assert!(store.remove(CC).is_err());
    assert!(rig.read().versions.contains_key("1"));
    assert!(rig.folder("1").join(ENTRY).exists());
    assert!(rig.folder("2").join(ENTRY).exists());

    fs::remove_file(odd).unwrap();
    store.remove(CC).unwrap();
    assert!(rig.read().versions.is_empty());
    assert!(!rig.folder("1").exists() && !rig.folder("2").exists());
}

#[test]
fn install_state_clears_a_damaged_copy_but_neither_a_running_nor_a_foreign_one() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    let clear = || rig.store.clear_damaged(CC, &target("2"));
    let license = rig.folder("2").join("package/license");
    let running = rig.store.selected(CC, SelectionMode::Launch).unwrap();
    // What Finder leaves is no damage.
    fs::write(rig.folder("2").join("package/.DS_Store"), b"finder").unwrap();
    rig.selected("2");
    clear().unwrap();
    rig.selected("2");

    fs::remove_file(&license).unwrap();
    refuse(clear(), "busy");
    assert!(rig.folder("2").join(ENTRY).exists());
    drop(running);
    clear().unwrap();
    assert!(!rig.folder("2").exists());
    let state = rig.read();
    assert_eq!((state.selected, state.rollback), (None, None));
    assert!(state.versions.contains_key("1") && !state.versions.contains_key("2"));

    // Brought back from a backup, the folder has another number.
    for (entry, ours) in [("synthetic executable bytes", true), ("another", false)] {
        rig.install("2", OutgoingSelection::None);
        fs::rename(rig.folder("2"), rig.root.join(format!("moved-{ours}"))).unwrap();
        copy_files(&rig.folder("2"));
        fs::write(&license, b"changed").unwrap();
        fs::write(rig.folder("2").join(ENTRY), entry).unwrap();
        clear().unwrap();
        assert_eq!(rig.folder("2").exists(), !ours);
        assert_eq!(rig.read().versions.contains_key("2"), !ours);
    }
}

#[test]
fn install_state_refuses_replaced_pending_and_modified_copies_on_reselection() {
    for (committed, extra) in [(true, false), (true, true), (false, false)] {
        let rig = Rig::new();
        rig.install("1", OutgoingSelection::None);
        let mut job = rig.place("2");
        if committed {
            job.commit("2", OutgoingSelection::Usable("1"), || Ok(target("2")))
                .unwrap();
        }
        job.simulate_stop();

        let folder = rig.folder("2");
        fs::rename(&folder, rig.folder("external-move")).unwrap();
        copy_files(&folder);
        if committed && extra {
            fs::write(folder.join("extra"), b"not recorded").unwrap();
        } else if committed {
            fs::write(folder.join("package/license"), b"licensE").unwrap();
        }

        let store = rig.restart();
        refuse(store.begin(CC, target("2")).unwrap().existing(), "conflict");
        assert_eq!(
            fs::read(folder.join(ENTRY)).unwrap(),
            b"synthetic executable bytes"
        );
        assert_eq!(folder.join("extra").exists(), extra);
        if committed && !extra {
            assert_eq!(
                fs::read(folder.join("package/license")).unwrap(),
                b"licensE"
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn install_state_collision_key_handles_portable_and_non_utf8_names() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    for (version, foreign) in [
        ("2-RC", "2-rc"),
        ("2-ss", "2-ß"),
        ("2.3", "２.３"),
        ("2-k", "2-K"),
        ("2-dot", "2-dot."),
        ("2-space", "2-space "),
    ] {
        let path = rig.folder(foreign);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("foreign"), b"keep me").unwrap();
        refuse(
            rig.store.begin(CC, target(version)).unwrap().existing(),
            "conflict",
        );
        assert_eq!(fs::read(path.join("foreign")).unwrap(), b"keep me");
    }
    let invalid = rig
        .folder("1")
        .with_file_name(OsStr::from_bytes(b"3.1\xff"));
    let distinct = rig.folder("3.10");
    fs::create_dir(&invalid).unwrap();
    fs::create_dir(&distinct).unwrap();
    assert!(rig
        .store
        .begin(CC, target("3.1"))
        .unwrap()
        .existing()
        .unwrap()
        .is_none());
    rig.store.remove(CC).unwrap();
    assert!(invalid.is_dir() && distinct.is_dir());
}

#[test]
fn install_state_records_no_device_number() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(rig.folder(".install-state.json")).unwrap()).unwrap();
    let recorded = &state["versions"]["1"]["directory"];
    assert!(recorded.is_u64(), "{recorded}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let inode = fs::metadata(rig.folder("1")).unwrap().ino();
        assert_eq!(recorded.as_u64(), Some(inode));
    }
}

#[test]
fn install_state_unchanged_files_are_hashed_once_and_rewritten_files_again() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    let store = rig.restart();
    let hashed = || {
        let before = disk::HASHED.get();
        let result = store.selected(CC, SelectionMode::Status);
        (disk::HASHED.get() - before, result)
    };
    assert_eq!(hashed().0, 2);
    assert_eq!(hashed().0, 0);

    // On Unix, the same size and the same modification time still count as a change.
    #[cfg(unix)]
    {
        let license = rig.folder("1").join("package/license");
        let written = fs::metadata(&license).unwrap().modified().unwrap();
        fs::remove_file(&license).unwrap();
        fs::write(&license, b"another").unwrap();
        let file = fs::File::options().write(true).open(&license).unwrap();
        file.set_modified(written).unwrap();
        let (count, result) = hashed();
        assert_eq!(count, 2);
        refuse(result, "conflict");
    }
}

#[test]
fn install_state_remove_rechecks_launch_pins_and_preserves_a_carried_extra() {
    let mut rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.store.check_remove_busy(CC).unwrap();
    let launch = rig
        .store
        .clone()
        .selected(CC, SelectionMode::Launch)
        .unwrap()
        .unwrap();
    let first = launch.guard.unwrap();
    let second = rig
        .store
        .selected(CC, SelectionMode::Launch)
        .unwrap()
        .unwrap()
        .guard
        .unwrap();
    refuse(rig.store.remove(CC), "busy");
    rig.install("2", OutgoingSelection::Usable("1"));
    rig.install("3", OutgoingSelection::Usable("2"));
    assert!(rig.folder("1").exists());
    drop(second);
    rig.store.recover(CC).unwrap();
    refuse(rig.store.remove(CC), "busy");

    // Reacquire the carried host's pin before the first cleanup in the new process. A
    // version recorded for another directory is not the one that host runs from.
    rig.store = rig.restart();
    let other = rig.read().versions["2"].directory;
    refuse(rig.store.pin_carried(CC, "1", other), "conflict");
    let carried = rig
        .store
        .pin_carried(CC, first.version(), first.directory_id())
        .unwrap();
    drop(first);
    rig.store.recover(CC).unwrap();
    assert!(rig.folder("1").exists());
    refuse(rig.store.remove(CC), "busy");
    drop(carried);
    rig.store.recover(CC).unwrap();
    assert!(!rig.folder("1").exists());
    assert_eq!(rig.read().rollback.as_deref(), Some("2"));
    rig.selected("3");
    rig.store.remove(CC).unwrap();
    assert!(!rig.folder("2").exists() && !rig.folder("3").exists());
}

#[test]
fn install_state_remove_is_not_queued_while_a_job_or_lock_is_active() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    let job = rig.store.begin(CC, target("2")).unwrap();
    refuse(rig.store.remove(CC), "busy");
    drop(job);
    let lock = rig.store.lock(CC).unwrap();
    refuse(rig.store.check_remove_busy(CC), "busy");
    refuse(rig.store.remove(CC), "busy");
    drop(lock);
    rig.selected("1");
}

#[test]
fn install_state_same_folder_keeps_rollback_and_unusable_outgoing_is_not_promoted() {
    let rig = Rig::new();
    rig.install("1-RC", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1-RC"));
    rig.place("3").simulate_stop();
    let mut job = rig.store.begin(CC, target("2")).unwrap();
    refuse(
        job.commit("wrong", OutgoingSelection::Unusable("2"), || {
            Ok(target("2"))
        }),
        "conflict",
    );
    job.commit("2", OutgoingSelection::Unusable("2"), || Ok(target("2")))
        .unwrap();
    drop(job);
    let mut job = rig.store.begin(CC, target("3")).unwrap();
    for stale in [OutgoingSelection::None, OutgoingSelection::Usable("1-RC")] {
        refuse(job.commit("3", stale, || Ok(target("3"))), "conflict");
    }
    drop(job);
    rig.selected("2");
    assert_eq!(rig.read().versions["3"].phase, Phase::Placed);
    assert_eq!(rig.read().rollback.as_deref(), Some("1-RC"));

    let mut job = rig.store.begin(CC, target("1-RC")).unwrap();
    assert_eq!(
        job.existing().unwrap(),
        Some(rig.folder("1-RC").join(ENTRY))
    );
    job.commit("1-RC", OutgoingSelection::Unusable("2"), || {
        Ok(target("1-RC"))
    })
    .unwrap();
    drop(job);
    rig.selected("1-RC");
    assert_eq!(rig.read().rollback, None);
    assert!(!rig.folder("2").exists() && !rig.folder("3").exists());
}

#[test]
fn install_state_artifact_change_or_name_collision_keeps_existing_bytes() {
    let rig = Rig::new();
    rig.install("1-RC", OutgoingSelection::None);
    let pin = rig
        .store
        .selected(CC, SelectionMode::Launch)
        .unwrap()
        .unwrap()
        .guard;
    rig.install("2", OutgoingSelection::Usable("1-RC"));
    let different = target_with_digest("1-RC", "cd");
    refuse(
        rig.store.begin(CC, different.clone()).unwrap().existing(),
        "conflict",
    );
    refuse(
        rig.store.begin(CC, target("1-rc")).unwrap().existing(),
        "conflict",
    );
    drop(pin);
    refuse(
        rig.store.begin(CC, target("1-rc")).unwrap().existing(),
        "conflict",
    );

    let mut job = rig.store.begin(CC, target("1-RC")).unwrap();
    assert!(job.existing().unwrap().is_some());
    refuse(
        job.commit("1-RC", OutgoingSelection::Usable("2"), || Ok(different)),
        "conflict",
    );
    drop(job);
    rig.selected("2");
    assert_eq!(
        fs::read(rig.folder("1-RC").join(ENTRY)).unwrap(),
        b"synthetic executable bytes"
    );

    let (mut job, stage) = rig.prepare("4.0");
    job.record_placement(|| Ok(target("4.0"))).unwrap();
    fs::create_dir(rig.folder("４.０")).unwrap();
    refuse(job.publish_placement(), "conflict");
    job.abort().unwrap();
    assert!(!stage.exists());
    assert!(rig.folder("４.０").is_dir());
}

#[test]
fn install_state_damaged_record_refuses_all_removal() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    let path = rig.folder(".install-state.json");
    let valid = fs::read(&path).unwrap();
    for field in ["directory", "inventory"] {
        let mut damaged: serde_json::Value = serde_json::from_slice(&valid).unwrap();
        damaged["versions"]["2"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        fs::write(&path, serde_json::to_vec(&damaged).unwrap()).unwrap();
        refuse(
            rig.store.selected(CC, SelectionMode::Status),
            "install_state_damaged",
        );
        refuse(rig.store.remove(CC), "install_state_damaged");
        assert!(rig.folder("1").join(ENTRY).exists());
        assert!(rig.folder("2").join(ENTRY).exists());
    }
    fs::write(path, valid).unwrap();
    rig.selected("2");
}

#[cfg(unix)]
#[test]
fn install_state_refuses_symlinked_parents_and_nested_entries_before_mutation() {
    use std::os::unix::fs::symlink;

    for parent in [
        "harnesses",
        "harnesses/claude-code",
        "harnesses/claude-code/2",
        "harnesses/claude-code/2/package",
        "harnesses/claude-code/2/package/claude",
    ] {
        let rig = Rig::new();
        rig.install("1", OutgoingSelection::None);
        rig.install("2", OutgoingSelection::Usable("1"));
        let path = rig.root.join(parent);
        let moved = rig.root.join("outside");
        fs::rename(&path, &moved).unwrap();
        symlink(&moved, &path).unwrap();
        refuse(rig.store.selected(CC, SelectionMode::Launch), "unsafe_path");
        refuse(rig.store.begin(CC, target("3")), "unsafe_path");
        refuse(rig.store.remove(CC), "unsafe_path");
        assert!(!rig.folder("3").exists());
        assert!(rig.folder("1").join(ENTRY).exists());
        assert!(moved.exists());
        fs::remove_file(&path).unwrap();
        fs::rename(moved, path).unwrap();
        rig.selected("2");
    }
}

#[test]
fn install_state_exclusive_publication_keeps_an_empty_destination() {
    let rig = Rig::new();
    let from = rig.root.join("stage");
    let to = rig.root.join("foreign");
    fs::create_dir(&from).unwrap();
    fs::write(from.join("entry"), b"new image").unwrap();
    fs::create_dir(&to).unwrap();
    assert!(crate::publish_new::publish_new(&from, &to).is_err());
    assert_eq!(fs::read_dir(to).unwrap().count(), 0);
    assert!(from.join("entry").is_file());
}

#[cfg(unix)]
#[test]
fn install_state_staged_symlink_is_never_probed_or_cleaned_through() {
    let rig = Rig::new();
    let (mut job, stage) = rig.prepare("1");
    let outside = rig.root.join("outside");
    fs::rename(stage.join("package"), &outside).unwrap();
    std::os::unix::fs::symlink(&outside, stage.join("package")).unwrap();
    refuse(job.staged_entry(), "unsafe_path");
    refuse(job.record_placement(|| Ok(target("1"))), "unsafe_path");
    refuse(job.abort(), "unsafe_path");
    assert!(outside.join("claude").is_file());
    assert!(!rig.folder("1").exists());
    assert!(rig.read().versions.is_empty());
}

#[test]
fn install_state_startup_prunes_a_retired_placement_but_keeps_both_slots_and_a_placement() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    rig.install("2", OutgoingSelection::Usable("1"));
    rig.place("3").simulate_stop();
    rig.place("4").simulate_stop();

    // Model a stop after a commit has marked an interrupted placement retired but
    // before the now-extra folder can be deleted.
    let mut state = rig.read();
    state.versions.get_mut("3").unwrap().phase = Phase::Retired;
    rig.store.layout(CC).write(&state).unwrap();
    rig.restart().recover(CC).unwrap();
    assert!(!rig.folder("3").exists());
    assert_eq!(rig.read().versions["4"].phase, Phase::Placed);
    assert!(rig.folder("1").exists() && rig.folder("4").exists());
    rig.selected("2");
}

#[test]
fn install_state_changed_default_is_refused_before_recording_and_before_switch() {
    let rig = Rig::new();
    rig.install("1", OutgoingSelection::None);
    let (mut job, stage) = rig.prepare("2");
    refuse(job.record_placement(|| Ok(target("3"))), "conflict");
    assert!(!rig.read().versions.contains_key("2"));
    job.record_placement(|| Ok(target("2"))).unwrap();
    job.publish_placement().unwrap();
    refuse(
        job.commit("2", OutgoingSelection::Usable("1"), || Ok(target("3"))),
        "conflict",
    );
    job.abort().unwrap();
    assert!(!stage.exists() && !rig.folder("2").exists());
    assert!(!rig.read().versions.contains_key("2"));
    rig.selected("1");
}

/// What the list offers for OpenCode with this set of plugins, whose packages all have the
/// digest `package`.
fn opencode(revision: &str, package: &str) -> InstallTarget {
    use crate::harness_versions::{list_tests, Document};
    let platform = ArtifactPlatform::native().unwrap().as_str();
    let (entry, _) = opencode_entry();
    let sign_ins = list_tests::sign_ins(revision, |name, _| {
        serde_json::json!({"url": format!("http://127.0.0.1/{name}"),
            "sha256": package.repeat(64), "bytes": 1})
    });
    let list = serde_json::json!({
        "format": "harness-versions/v1", "seq": 1, "issued_at": "2040-01-01T00:00:00Z",
        "valid_until": "2040-01-02T00:00:00Z",
        "harnesses": {"opencode": {"default": "2.6.7", "versions": [{
            "version": "2.6.7", "label": "verified", "min_level": 2, "sign_ins": sign_ins,
            "artifacts": {platform: {"url": "http://127.0.0.1/opencode", "kind": "tgz",
                "sha256": "a".repeat(64), "entry": entry}},
        }]}},
    });
    let now = list_tests::now();
    let list = Document::parse(&list.to_string()).unwrap();
    let default = list.eligible_default(Harness::OpenCode.into(), platform, now);
    InstallTarget::from(&default.unwrap())
}

fn opencode_entry() -> (&'static str, &'static str) {
    let name = if cfg!(windows) {
        "package/bin/opencode.exe"
    } else {
        "package/bin/opencode"
    };
    (name, "package/bin")
}

/// A list that changes during a download decides about it, also when only the plugins or
/// only their revision changed.
#[test]
fn install_state_refuses_a_set_of_plugins_the_list_no_longer_names() {
    for (now_listed, taken) in [
        (opencode("1", "b"), true),
        (opencode("2", "b"), false),
        (opencode("1", "c"), false),
    ] {
        let rig = Rig::new();
        let target = opencode("1", "b");
        let mut job = rig.store.begin(Harness::OpenCode, target.clone()).unwrap();
        let stage = job.create_stage().unwrap().to_owned();
        let (entry, folder) = opencode_entry();
        fs::create_dir_all(stage.join(folder)).unwrap();
        fs::write(stage.join(entry), b"synthetic executable bytes").unwrap();
        for plugin in ["anthropic", "openai", "antigravity", "claustrum"] {
            let own =
                format!("sign-ins/{plugin}-auth/node_modules/@cortexkit/opencode-{plugin}-auth");
            fs::create_dir_all(stage.join(&own)).unwrap();
            fs::write(stage.join(own).join("package.json"), b"{}").unwrap();
        }
        let recorded = job.record_placement(|| Ok(now_listed));
        if taken {
            recorded.unwrap();
        } else {
            refuse(recorded, "conflict");
        }
        job.abort().unwrap();
    }
}
