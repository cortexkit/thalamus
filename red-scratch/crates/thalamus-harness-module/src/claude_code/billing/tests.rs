use super::*;
use serde_json::{json, Value};

const T: u64 = 1_790_000_000_000;

/// A data home in a scratch folder, with the module root `thalamus-harness` in it, and the
/// billing of a Claude Code host keeping its sessions there.
struct Home {
    dir: tempfile::TempDir,
    billing: Billing,
}

impl Home {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let billing = Billing::new(&dir.path().join("thalamus-harness/claude-code"));
        Self { dir, billing }
    }

    fn host_folder(&self) -> PathBuf {
        self.dir.path().join("thalamus-harness/claude-code")
    }

    /// A session's private folder with its config folder, as a launch prepares it.
    fn session(&self) -> uuid::Uuid {
        let id = uuid::Uuid::new_v4();
        std::fs::create_dir_all(self.session_folder(id).join("config")).unwrap();
        id
    }

    fn session_folder(&self, id: uuid::Uuid) -> PathBuf {
        self.host_folder().join("sessions").join(id.to_string())
    }

    /// The roots file as Astrocyte reads it.
    fn file(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.host_folder().join(ROOTS)).unwrap()).unwrap()
    }

    /// Astrocyte's acknowledgement file, listing `sessions` as read through.
    fn acknowledge(&self, sessions: &[uuid::Uuid]) {
        let acks = self.dir.path().join("astrocyte/acks");
        std::fs::create_dir_all(&acks).unwrap();
        let read: Vec<Value> = sessions
            .iter()
            .map(|id| json!({"session": id.to_string(), "at_ms": T}))
            .collect();
        std::fs::write(
            acks.join("claude-code.json"),
            json!({"version": 1, "read_through": read}).to_string(),
        )
        .unwrap();
    }
}

#[test]
fn claude_billing_never_shrinks_an_advanced_return_cutoff() {
    let home = Home::new();
    let id = home.session();
    let journal = home
        .session_folder(id)
        .canonicalize()
        .unwrap()
        .join("config/projects/session.jsonl");
    home.billing
        .declare(id, "session-ref", "prefrontal-core", "caller-session")
        .unwrap();
    home.billing
        .advance_return_cut(&journal, "session-ref", &id.to_string(), 200)
        .unwrap();
    home.billing
        .advance_return_cut(&journal, "session-ref", &id.to_string(), 100)
        .unwrap();
    assert_eq!(home.file()["roots"][0]["imported_through_bytes"], 200);
    home.billing
        .declare_with_cut(
            id,
            "session-ref",
            "prefrontal-core",
            "caller-session",
            Some(100),
        )
        .unwrap();
    assert_eq!(home.file()["roots"][0]["imported_through_bytes"], 200);
}

/// The entry names the session's config folder with symlinks resolved, exactly
/// `<data home>/thalamus-harness/claude-code/sessions/<session>/config`, in the contract's
/// shape. A session whose config folder a symlink takes elsewhere is refused, and nothing
/// is written for it.
#[test]
fn the_entry_names_the_sessions_config_folder_exactly() {
    let real = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(real.path().join("home")).unwrap();
    let link = real.path().join("link");
    crate::tests::symlink_dir(real.path().join("home"), &link).unwrap();
    let billing = Billing::new(&link.join("thalamus-harness/claude-code"));
    billing.set_owner_session(false);
    let id = uuid::Uuid::new_v4();
    let folder = link
        .join("thalamus-harness/claude-code/sessions")
        .join(id.to_string());
    std::fs::create_dir_all(folder.join("config")).unwrap();
    billing
        .declare(id, "runner/worker", "prefrontal-core", "runner-session")
        .unwrap();
    let expected = real
        .path()
        .canonicalize()
        .unwrap()
        .join("home/thalamus-harness/claude-code/sessions")
        .join(id.to_string())
        .join("config");
    let file: Value =
        serde_json::from_slice(&std::fs::read(billing.roots_file()).unwrap()).unwrap();
    assert_eq!(
        file,
        json!({"version": 1, "roots": [{
            "session": id.to_string(),
            "session_ref": "runner/worker",
            "path": expected,
            "owner_principal": "prefrontal-core",
            "state": "active",
            "done_at_ms": null,
        }]})
    );
    // A config folder that is a symlink to somewhere else is refused.
    let elsewhere = real.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let aliased = uuid::Uuid::new_v4();
    let aliased_folder = link
        .join("thalamus-harness/claude-code/sessions")
        .join(aliased.to_string());
    std::fs::create_dir_all(&aliased_folder).unwrap();
    crate::tests::symlink_dir(&elsewhere, aliased_folder.join("config")).unwrap();
    let refused = billing
        .declare(
            aliased,
            "runner/aliased",
            "prefrontal-core",
            "runner-session",
        )
        .unwrap_err();
    assert!(refused.contains("resolves to"), "{refused}");
    // A session with no config folder can't be declared either.
    let missing = billing
        .declare(
            uuid::Uuid::new_v4(),
            "runner/missing",
            "prefrontal-core",
            "runner-session",
        )
        .unwrap_err();
    assert!(missing.contains("can't be resolved"), "{missing}");
    let file: Value =
        serde_json::from_slice(&std::fs::read(billing.roots_file()).unwrap()).unwrap();
    assert_eq!(file["roots"].as_array().unwrap().len(), 1, "{file}");
}

/// Every rewrite replaces the whole file and keeps every other entry, the ones an earlier
/// module run wrote included; no temporary file is left, and the file is the owner's
/// alone.
#[test]
fn an_atomic_rewrite_keeps_the_other_entries() {
    let home = Home::new();
    let (a, b, c) = (home.session(), home.session(), home.session());
    home.billing
        .declare(a, "runner/a", "prefrontal-core", "runner-session")
        .unwrap();
    home.billing
        .declare(b, "runner/b", "example-owner", "runner-session")
        .unwrap();
    // The module restarts: a new host reads the file it finds.
    let again = Billing::new(&home.host_folder());
    again
        .declare(c, "runner/c", "prefrontal-core", "runner-session")
        .unwrap();
    again.retire(a, T).unwrap();
    let file = home.file();
    let roots = file["roots"].as_array().unwrap();
    let state = |id: uuid::Uuid| {
        roots
            .iter()
            .find(|root| root["session"] == id.to_string())
            .map(|root| (root["state"].clone(), root["owner_principal"].clone()))
    };
    assert_eq!(state(a), Some((json!("done"), json!("prefrontal-core"))));
    assert_eq!(state(b), Some((json!("active"), json!("example-owner"))));
    assert_eq!(state(c), Some((json!("active"), json!("prefrontal-core"))));
    assert_eq!(roots.len(), 3);
    let leftovers: Vec<_> = std::fs::read_dir(home.host_folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    crate::tests::assert_private_file(&home.host_folder().join(ROOTS));
}

#[test]
fn an_unsynced_folder_removal_keeps_the_billing_root_until_a_synced_retry() {
    use std::sync::atomic::Ordering;
    let home = Home::new();
    let id = home.session();
    home.billing
        .declare(id, "runner/session", "prefrontal-core", "runner-session")
        .unwrap();
    home.billing.retire(id, T).unwrap();
    home.acknowledge(&[id]);
    let before = home.file();
    home.billing
        .fail_session_directory_sync
        .store(true, Ordering::Relaxed);
    let remove = || {
        home.billing
            .delete_when_ready(id, T + DELETE_AFTER_MS, false)
    };
    assert!(
        remove().is_err(),
        "a failed parent-directory sync must keep the billing root"
    );
    assert!(
        !home.session_folder(id).exists(),
        "the failure happens after unlinking the folder"
    );
    assert_eq!(home.file(), before);
    assert!(
        remove().is_err(),
        "a retry must sync even if the folder is already absent"
    );
    assert_eq!(home.file(), before);
    home.billing
        .fail_session_directory_sync
        .store(false, Ordering::Relaxed);
    assert_eq!(remove(), Ok(Deletion::Deleted));
    assert_eq!(home.file()["roots"], json!([]));
}

/// Retiring a session marks it done with the time of the write that first says so; a
/// later retirement keeps that time, and a done session is never declared active again.
#[test]
fn done_stamps_the_time_of_its_first_write() {
    let home = Home::new();
    let id = home.session();
    home.billing
        .declare(id, "runner/a", "prefrontal-core", "runner-session")
        .unwrap();
    assert_eq!(home.file()["roots"][0]["done_at_ms"], Value::Null);
    assert_eq!(home.billing.retire(id, T).unwrap(), Some(T));
    assert_eq!(home.file()["roots"][0]["state"], "done");
    assert_eq!(home.file()["roots"][0]["done_at_ms"], T);
    assert_eq!(home.billing.retire(id, T + 5_000).unwrap(), Some(T));
    assert_eq!(home.file()["roots"][0]["done_at_ms"], T);
    let refused = home
        .billing
        .declare(id, "runner/a", "prefrontal-core", "runner-session")
        .unwrap_err();
    assert!(refused.contains("retired"), "{refused}");
    assert_eq!(home.file()["roots"][0]["state"], "done");
    // A session never declared has nothing to retire.
    assert_eq!(home.billing.retire(uuid::Uuid::new_v4(), T).unwrap(), None);
}

/// A done session's folder is deleted only once Astrocyte's acknowledgement lists it and
/// an hour has passed since it became done: never without the acknowledgement, however
/// long it waits, and not before the hour. Its entry goes with it; an active session is
/// never deleted.
#[test]
fn a_done_folder_is_deleted_only_after_the_ack_and_an_hour() {
    let home = Home::new();
    let (id, other, active) = (home.session(), home.session(), home.session());
    for (session, reference) in [(id, "runner/a"), (other, "runner/b"), (active, "runner/c")] {
        home.billing
            .declare(session, reference, "prefrontal-core", "runner-session")
            .unwrap();
    }
    home.billing.retire(id, T).unwrap();
    home.billing.retire(other, T).unwrap();
    // No acknowledgement file at all: kept, a month on as well.
    for now in [T, T + DELETE_AFTER_MS, T + 30 * OVERDUE_MS] {
        assert_eq!(
            home.billing.delete_when_ready(id, now, false),
            Ok(Deletion::Waiting)
        );
    }
    // An acknowledgement of another session, or of another version, doesn't count.
    home.acknowledge(&[other]);
    assert_eq!(
        home.billing
            .delete_when_ready(id, T + 2 * DELETE_AFTER_MS, false),
        Ok(Deletion::Waiting)
    );
    let acks = home.dir.path().join("astrocyte/acks/claude-code.json");
    std::fs::write(
        &acks,
        json!({"version": 2, "read_through": [{"session": id.to_string(), "at_ms": T}]})
            .to_string(),
    )
    .unwrap();
    assert_eq!(
        home.billing
            .delete_when_ready(id, T + 2 * DELETE_AFTER_MS, false),
        Ok(Deletion::Waiting)
    );
    assert!(home.session_folder(id).exists());
    // Acknowledged, but the hour since it became done hasn't passed.
    home.acknowledge(&[id, other, active]);
    assert_eq!(
        home.billing
            .delete_when_ready(id, T + DELETE_AFTER_MS - 1, false),
        Ok(Deletion::Waiting)
    );
    assert!(home.session_folder(id).exists());
    // Acknowledged and an hour on: the folder and the entry go, the others stay.
    assert_eq!(
        home.billing
            .delete_when_ready(id, T + DELETE_AFTER_MS, false),
        Ok(Deletion::Deleted)
    );
    assert!(!home.session_folder(id).exists());
    let listed: Vec<Value> = home.file()["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|root| root["session"].clone())
        .collect();
    assert!(!listed.contains(&json!(id.to_string())), "{listed:?}");
    assert_eq!(listed.len(), 2, "{listed:?}");
    // Asked again, a deleted session stays deleted.
    assert_eq!(
        home.billing
            .delete_when_ready(id, T + DELETE_AFTER_MS, false),
        Ok(Deletion::Deleted)
    );
    // An active session is never deleted, whatever Astrocyte says.
    assert!(home
        .billing
        .delete_when_ready(active, T + 30 * OVERDUE_MS, false)
        .is_err());
    assert!(home.session_folder(active).exists());
}

#[cfg(feature = "test-support")]
#[test]
fn the_test_reader_watermark_has_to_cover_a_done_sessions_grace_period() {
    let mut home = Home::new();
    let watermark = home.dir.path().join("watermark");
    home.billing.test_reader_watermark = Some(watermark.clone());
    let (done, active) = (home.session(), home.session());
    for (id, reference) in [(done, "runner/a"), (active, "runner/b")] {
        home.billing
            .declare(id, reference, "prefrontal-core", "runner-session")
            .unwrap();
    }
    home.billing.retire(done, T).unwrap();
    assert_eq!(home.billing.reader_ready(done, T, false), Ok(false));
    std::fs::write(&watermark, (T + DELETE_AFTER_MS - 1).to_string()).unwrap();
    assert_eq!(home.billing.reader_ready(done, T, false), Ok(false));
    assert_eq!(
        home.billing.delete_when_ready(done, T, false),
        Ok(Deletion::Waiting)
    );
    std::fs::write(&watermark, (T + DELETE_AFTER_MS).to_string()).unwrap();
    assert_eq!(home.billing.reader_ready(done, T, false), Ok(true));
    assert_eq!(
        home.billing.delete_when_ready(done, T, false),
        Ok(Deletion::Deleted)
    );
    assert!(!home.session_folder(done).exists());
    assert!(home.billing.delete_when_ready(active, T, false).is_err());
    assert!(home.session_folder(active).exists());
}

/// A done session Astrocyte still hasn't acknowledged more than a day after it became
/// done is named in the module's health; one it acknowledged, or an active one, never is.
#[test]
fn an_unacknowledged_done_session_degrades_health_after_a_day() {
    let home = Home::new();
    let (id, active) = (home.session(), home.session());
    home.billing
        .declare(id, "runner/a", "prefrontal-core", "runner-session")
        .unwrap();
    home.billing
        .declare(active, "runner/b", "prefrontal-core", "runner-session")
        .unwrap();
    assert_eq!(home.billing.health_reason(T + 30 * OVERDUE_MS, false), None);
    home.billing.retire(id, T).unwrap();
    assert_eq!(home.billing.health_reason(T + OVERDUE_MS, false), None);
    let reason = home
        .billing
        .health_reason(T + OVERDUE_MS + 1, false)
        .unwrap();
    assert!(reason.contains(&id.to_string()), "{reason}");
    assert!(!reason.contains(&active.to_string()), "{reason}");
    home.acknowledge(&[id]);
    assert_eq!(home.billing.health_reason(T + OVERDUE_MS + 1, false), None);
}

/// A roots file the module can't read is never written over (it may list done sessions
/// still waiting for Astrocyte), and the module's health names it.
#[test]
fn a_roots_file_that_cant_be_read_is_never_written_over() {
    let home = Home::new();
    let id = home.session();
    std::fs::write(
        home.host_folder().join(ROOTS),
        "{\"version\": 1, \"roots\": [",
    )
    .unwrap();
    assert!(home
        .billing
        .declare(id, "runner/a", "prefrontal-core", "runner-session")
        .is_err());
    assert_eq!(
        std::fs::read_to_string(home.host_folder().join(ROOTS)).unwrap(),
        "{\"version\": 1, \"roots\": ["
    );
    assert!(home.billing.health_reason(T, false).is_some());
}

#[test]
fn owner_session_off_is_byte_identical() {
    let home = Home::new();
    home.billing.set_owner_session(false);
    let id = home.session();
    home.billing
        .declare(id, "reference", "prefrontal-core", "runner-name")
        .unwrap();
    let path = serde_json::to_string(
        &home
            .session_folder(id)
            .join("config")
            .canonicalize()
            .unwrap(),
    )
    .unwrap();
    let expected = format!(
        r#"{{"version":1,"roots":[{{"session":"{id}","session_ref":"reference","path":{path},"owner_principal":"prefrontal-core","state":"active","done_at_ms":null}}]}}"#
    );
    let bytes = std::fs::read_to_string(home.billing.roots_file()).unwrap();
    assert_eq!(bytes, expected);
    println!("ROOTS_BEFORE {bytes}");
}

#[test]
fn owner_session_on_is_written_and_old_entries_read_and_refresh_atomically() {
    // The shipped default: this stops compiling if the switch is committed off.
    const { assert!(STEP_KEY_AND_OWNER_SESSION) };
    let home = Home::new();
    let first = home.session();
    let second = home.session();
    home.billing.set_owner_session(false);
    home.billing
        .declare(first, "reference-a", "prefrontal-core", "runner-a")
        .unwrap();
    home.billing
        .declare(second, "reference-b", "prefrontal-core", "runner-b")
        .unwrap();
    let before = std::fs::read(home.billing.roots_file()).unwrap();
    let on = Billing::new(&home.host_folder());
    assert!(on
        .roots()
        .unwrap()
        .iter()
        .all(|root| root.owner_session.is_none()));
    assert!(on
        .refresh_owner_sessions(|reference| if reference == "reference-a" {
            Ok(Some("runner-a".into()))
        } else {
            Err("record unreadable".into())
        })
        .is_err());
    assert_eq!(
        std::fs::read(on.roots_file()).unwrap(),
        before,
        "no partial update"
    );
    on.refresh_owner_sessions(|reference| {
        Ok(Some(
            if reference == "reference-a" {
                "runner-a"
            } else {
                "runner-b"
            }
            .into(),
        ))
    })
    .unwrap();
    let after = std::fs::read(on.roots_file()).unwrap();
    let rows: Value = serde_json::from_slice(&after).unwrap();
    assert_eq!(rows["roots"][0]["owner_session"], "runner-a");
    assert_eq!(rows["roots"][1]["owner_session"], "runner-b");
    println!("ROOTS_AFTER {}", String::from_utf8(after.clone()).unwrap());
    let inode =
        thalamus_harness::files::identity(&std::fs::File::open(on.roots_file()).unwrap()).unwrap();
    on.refresh_owner_sessions(|_| panic!("already complete"))
        .unwrap();
    on.declare(first, "reference-a", "prefrontal-core", "runner-a")
        .unwrap();
    assert_eq!(
        thalamus_harness::files::identity(&std::fs::File::open(on.roots_file()).unwrap()).unwrap(),
        inode,
        "unchanged entries do not rewrite"
    );
    assert_eq!(std::fs::read(on.roots_file()).unwrap(), after);
    let third = home.session();
    on.declare(third, "reference-c", "prefrontal-core", "runner-c")
        .unwrap();
    assert_eq!(
        on.roots().unwrap()[2].owner_session.as_deref(),
        Some("runner-c")
    );
    on.set_owner_session(false);
    on.retire(third, T).unwrap();
    assert!(home.file()["roots"]
        .as_array()
        .unwrap()
        .iter()
        .all(|root| root.get("owner_session").is_none()));
}
