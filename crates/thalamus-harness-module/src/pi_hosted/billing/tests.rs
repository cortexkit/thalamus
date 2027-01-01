use super::*;
use serde_json::{json, Value};

const OWNER: &str = "ses_core_bound_conversation";
const AT: u64 = 1_791_850_000_000;
const ACK: &[u8] = b"{\"version\":1,\"read_through\":[{\"session\":\"ses_core_bound_conversation\",\"at_ms\":1791850000000}]}\n";
const EMPTY: &[u8] = b"{\"version\":1,\"read_through\":[]}\n";

struct Rig {
    _temp: tempfile::TempDir,
    billing: Billing,
}

impl Rig {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = temp
            .path()
            .canonicalize()
            .unwrap()
            .join("cortexkit/thalamus-harness");
        fs::create_dir_all(&data).unwrap();
        Self {
            _temp: temp,
            billing: Billing::new(&data),
        }
    }

    fn launch(&self, name: &str, owner: &str) -> Launch {
        serde_json::from_value(json!({
            "open_id":uuid::Uuid::new_v4(), "project_root":"/", "session_ref":name,
            "owner_session":owner, "owner_principal":"prefrontal-core",
            "private_host_paths":{"holder_id":"unused", "session_dir": self.billing.data.join("pi-sessions").join(name)}
        })).unwrap()
    }

    fn write_ack(&self, bytes: &[u8]) {
        let path = self.billing.acks.as_ref().unwrap();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }

    fn declare(&self, launch: &Launch) -> Result<(), DeclareError> {
        self.billing
            .declare(launch.private_host_paths.as_ref().unwrap(), launch)
    }

    fn file(&self) -> Value {
        serde_json::from_slice(&fs::read(self.billing.source.file()).unwrap()).unwrap()
    }
}

fn dir(launch: &Launch) -> &Path {
    &launch.private_host_paths.as_ref().unwrap().session_dir
}

#[test]
fn pi_billing_declares_a_pending_move_only_for_its_matching_existing_journal() {
    let rig = Rig::new();
    let mut launch = rig.launch("incoming", OWNER);
    let paths = launch.private_host_paths.clone().unwrap();
    fs::create_dir_all(&paths.session_dir).unwrap();
    let journal = paths.session_dir.join(JOURNAL);
    let original = b"{\"type\":\"session\",\"id\":\"incoming\"}\n";
    fs::write(&journal, original).unwrap();
    launch.native_id = Some(thalamus_harness::contract::NativeSessionId(
        "another".into(),
    ));
    assert!(matches!(
        rig.billing.declare_imported(&paths, &launch, None),
        Err(DeclareError::Taken)
    ));
    launch.native_id = Some(thalamus_harness::contract::NativeSessionId(
        "incoming".into(),
    ));
    assert!(matches!(rig.declare(&launch), Err(DeclareError::Taken)));
    rig.billing.declare_imported(&paths, &launch, None).unwrap();
    rig.billing.bind(&launch, "incoming", false).unwrap();
    assert_eq!(rig.file()["roots"][0]["session"], "incoming");
    assert_eq!(fs::read(journal).unwrap(), original);
}

/// After the data folder came to another path, the declarations and the stored launches
/// both still name the old one.
#[test]
fn pi_billing_follows_a_moved_data_folder() {
    let rig = Rig::new();
    let launch = rig.launch("moved", OWNER);
    rig.declare(&launch).unwrap();
    rig.billing.bind(&launch, "native", false).unwrap();
    fs::write(
        dir(&launch).join(JOURNAL),
        "{\"type\":\"session\",\"id\":\"native\"}\n",
    )
    .unwrap();
    let data = rig.billing.data.with_file_name("restored");
    fs::rename(&rig.billing.data, &data).unwrap();
    let rig = Rig {
        _temp: rig._temp,
        billing: Billing::new(&data),
    };
    let mut today = rig.launch("moved", OWNER);
    today.native_id = Some(thalamus_harness::contract::NativeSessionId("native".into()));
    assert_ne!(dir(&today), dir(&launch));

    let keep = [dir(&launch).to_owned()].into();
    rig.billing.reconcile(&keep, AT).unwrap();
    let root = &rig.file()["roots"][0];
    assert_eq!(root["state"], "active", "the chat still exists");
    assert_eq!(
        root["path"],
        json!(dir(&today)),
        "its reader needs today's path"
    );
    rig.declare(&today).unwrap();
    // The chat is deleted before it ever started again, so its launch has the old path.
    assert!(!rig.billing.finish(&launch, AT).unwrap());
    assert_eq!(rig.file()["roots"][0]["state"], "done");
}

#[test]
fn pi_billing_never_shrinks_an_advanced_return_cutoff() {
    let rig = Rig::new();
    let mut launch = rig.launch("incoming", OWNER);
    let paths = launch.private_host_paths.clone().unwrap();
    rig.declare(&launch).unwrap();
    rig.billing.bind(&launch, "native", false).unwrap();
    let journal = paths.session_dir.join(JOURNAL);
    fs::write(&journal, b"{\"type\":\"session\",\"id\":\"native\"}\n").unwrap();
    launch.native_id = Some(thalamus_harness::contract::NativeSessionId("native".into()));
    rig.billing
        .advance_return_cut(&journal, "incoming", "native", 200)
        .unwrap();
    rig.billing
        .advance_return_cut(&journal, "incoming", "native", 100)
        .unwrap();
    assert_eq!(rig.file()["roots"][0]["imported_through_bytes"], 200);
    rig.billing
        .declare_imported(&paths, &launch, Some(100))
        .unwrap();
    assert_eq!(rig.file()["roots"][0]["imported_through_bytes"], 200);
}

#[test]
fn pi_billing_accepts_the_astrocyte_ack_samples_and_logs_unknown_version() {
    let dir = tempfile::tempdir().unwrap();
    let read = |bytes: &[u8]| {
        let file = dir.path().join("pi.json");
        fs::write(&file, bytes).unwrap();
        billing_roots::acknowledged("Pi", Some(&file))
    };
    assert_eq!(read(ACK), Acknowledged::from([(OWNER.into(), AT)]));
    assert_eq!(read(EMPTY), Acknowledged::new());
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<String>>>);
    impl crate::test_tracing::Capture for Log {
        fn event(&self, event: &tracing::Event<'_>) {
            self.0.lock().unwrap().push(format!("{event:?}"));
        }
    }
    let log = Log::default();
    let _capture = crate::test_tracing::enter(log.clone());
    assert!(read(br#"{"version":2,"read_through":[{"session":"ses_core_bound_conversation","at_ms":1791850000000}]}"#).is_empty());
    assert!(log
        .0
        .lock()
        .unwrap()
        .iter()
        .any(|event| event.contains("version 2")));
}

#[test]
fn pi_billing_requires_a_timely_ack_for_the_owner_not_the_native_id() {
    let rig = Rig::new();
    let launch = rig.launch("one", OWNER);
    rig.declare(&launch).unwrap();
    rig.billing.bind(&launch, "native", false).unwrap();
    fs::write(dir(&launch).join(JOURNAL), b"journal").unwrap();
    assert!(!rig.billing.finish(&launch, AT).unwrap());
    assert!(!rig.billing.finish(&launch, AT + 9).unwrap());
    assert_eq!(rig.file()["roots"][0]["done_at_ms"], AT);
    let health = crate::health::Health::default();
    for bytes in [
        EMPTY.to_vec(),
        serde_json::to_vec(&json!({"version":1,"read_through":[{"session":"native","at_ms":AT}]}))
            .unwrap(),
        serde_json::to_vec(&json!({"version":1,"read_through":[{"session":OWNER,"at_ms":AT-1}]}))
            .unwrap(),
    ] {
        rig.write_ack(&bytes);
        rig.billing.maintain(
            Some(&health),
            AT + OVERDUE_MS + 1,
            false,
            &done(&rig.billing),
        );
        assert!(dir(&launch).exists());
        assert_eq!(health.report().2["pi_billing_kept_folders"], 1);
        assert!(health.host_error(HEALTH).unwrap().contains(OWNER));
    }
    rig.write_ack(ACK);
    rig.billing
        .maintain(Some(&health), AT, false, &done(&rig.billing));
    assert!(!dir(&launch).exists());
    assert!(health.host_error(HEALTH).is_none());
    assert_eq!(health.report().2["pi_billing_kept_folders"], 0);
    assert_eq!(rig.file()["roots"], json!([]));
}

#[test]
fn pi_billing_keeps_several_unbound_paths_but_never_reuses_a_retained_owner() {
    let rig = Rig::new();
    let a = rig.launch("a", OWNER);
    let b = rig.launch("b", "another-owner");
    rig.declare(&a).unwrap();
    rig.declare(&b).unwrap();
    let initial = fs::read(rig.billing.source.file()).unwrap();
    rig.declare(&a).unwrap();
    assert_eq!(fs::read(rig.billing.source.file()).unwrap(), initial);
    let roots = rig.file()["roots"].as_array().unwrap().clone();
    assert_eq!(roots.len(), 2);
    assert!(roots.iter().all(|r| r["session"].is_null()));
    rig.billing.bind(&a, "first", false).unwrap();
    assert!(rig.billing.bind(&a, "different", false).is_err());
    rig.billing.bind(&a, "different", true).unwrap();
    assert_eq!(rig.file()["roots"][0]["session"], "different");
    let duplicate = rig.launch("duplicate", OWNER);
    assert!(matches!(
        rig.declare(&duplicate),
        Err(DeclareError::OwnerTaken)
    ));
    assert!(!dir(&duplicate).exists());
    assert!(rig.billing.mark_prompt(&a, "different").unwrap());
    assert!(!rig.billing.finish(&a, AT).unwrap());
    assert!(matches!(rig.declare(&a), Err(DeclareError::Taken)));
    assert!(matches!(
        rig.declare(&duplicate),
        Err(DeclareError::OwnerTaken)
    ));
    assert!(rig.billing.bind(&a, "another", true).is_err());
}

#[test]
fn pi_billing_sweep_removes_only_unused_orphans_and_refuses_redirects() {
    let rig = Rig::new();
    let known = rig.launch("known", "kept-known");
    let empty = rig.launch("empty", "unused");
    let handed = rig.launch("handed", "was-handed");
    for launch in [&known, &empty, &handed] {
        rig.declare(launch).unwrap();
    }
    rig.billing
        .bind(&empty, "attached-no-prompt", false)
        .unwrap();
    assert!(rig
        .billing
        .mark_prompt(&empty, "attached-no-prompt")
        .unwrap());
    rig.billing
        .undo_prompt_mark(&empty, "attached-no-prompt")
        .unwrap();
    rig.billing
        .bind(&handed, "attached-and-handed", false)
        .unwrap();
    assert!(rig
        .billing
        .mark_prompt(&handed, "attached-and-handed")
        .unwrap());
    let restarted = Billing::new(&rig.billing.data);
    restarted
        .reconcile(&[dir(&known).to_owned()].into(), AT)
        .unwrap();
    assert!(!dir(&empty).exists());
    let roots = rig.file()["roots"].as_array().unwrap().clone();
    assert_eq!(roots.len(), 2);
    assert_eq!(roots[0]["state"], "active");
    assert_eq!(roots[1]["state"], "done");
    assert_eq!(roots[1]["done_at_ms"], AT);

    let outside = rig.billing.data.join("outside");
    fs::rename(dir(&handed), &outside).unwrap();
    std::os::unix::fs::symlink(&outside, dir(&handed)).unwrap();
    rig.write_ack(
        br#"{"version":1,"read_through":[{"session":"was-handed","at_ms":1791850000000}]}"#,
    );
    restarted.maintain(None, AT, false, &done(&restarted));
    assert!(outside.join(PROMPT).exists());
    assert_eq!(rig.file()["roots"], Value::Array(roots));
}

/// Before 0.1.6, a start of the module took an imported chat whose first start had failed for
/// ended, and later its folder went.
#[test]
fn pi_billing_takes_back_that_a_chat_that_never_started_has_ended() {
    let rig = Rig::new();
    let [waiting, ended] = ["waiting", "ended"].map(|name| {
        let mut launch = rig.launch(name, name);
        launch.native_id = Some(serde_json::from_value(json!(name)).unwrap());
        let journal = dir(&launch).join(JOURNAL);
        private_dir(dir(&launch).parent().unwrap()).unwrap();
        private_dir(dir(&launch)).unwrap();
        let header = json!({"type":"session","version":3,"id":name,"cwd":"/"});
        fs::write(journal, format!("{header}\n")).unwrap();
        let paths = launch.private_host_paths.as_ref().unwrap();
        rig.billing.declare_imported(paths, &launch, None).unwrap();
        launch
    });
    rig.billing.reconcile(&Default::default(), AT).unwrap();
    let paths = waiting.private_host_paths.as_ref().unwrap();
    let start = |billing: &Billing| billing.declare_imported(paths, &waiting, None);
    assert!(matches!(start(&rig.billing), Err(DeclareError::Taken)));

    let restarted = Billing::new(&rig.billing.data);
    let folders = [dir(&waiting).to_owned()];
    restarted.reopen(&folders).unwrap();
    restarted
        .reconcile(&folders.into_iter().collect(), AT)
        .unwrap();
    restarted.maintain(None, AT, true, &done(&restarted));
    assert!(dir(&waiting).join(JOURNAL).exists());
    assert!(!dir(&ended).exists());
    start(&restarted).unwrap();
    assert_eq!(rig.file()["roots"][0]["state"], "active");
    assert_eq!(rig.file()["roots"][0]["done_at_ms"], Value::Null);
}

/// A start ends the folder of a chat in the archive. The chat can come back before the folder is
/// deleted: the same Pi session goes on in it, and another one doesn't get it.
#[test]
fn pi_billing_lets_a_chat_go_on_that_came_back_from_the_archive_after_a_start() {
    let rig = Rig::new();
    let mut chat = rig.launch("chat", OWNER);
    rig.declare(&chat).unwrap();
    rig.billing.bind(&chat, "native", false).unwrap();
    let journal = dir(&chat).join(JOURNAL);
    fs::write(&journal, b"{\"type\":\"session\",\"id\":\"native\"}\n").unwrap();

    let restarted = Billing::new(&rig.billing.data);
    restarted.reconcile(&Default::default(), AT).unwrap();
    assert_eq!(rig.file()["roots"][0]["state"], "done");
    let declare =
        |launch: &Launch| restarted.declare(launch.private_host_paths.as_ref().unwrap(), launch);
    for native in [None, Some("another")] {
        chat.native_id = native.map(|id| serde_json::from_value(json!(id)).unwrap());
        assert!(matches!(declare(&chat), Err(DeclareError::Taken)));
    }
    chat.native_id = Some(serde_json::from_value(json!("native")).unwrap());
    declare(&chat).unwrap();
    let root = &rig.file()["roots"][0];
    assert_eq!(root["state"], "active");
    assert_eq!(root["done_at_ms"], Value::Null);
    restarted.maintain(None, AT + DELETE_AFTER_MS, true, &Default::default());
    assert!(journal.exists());
}

/// A released chat's journal is read by the chat's readers until the runner erases the
/// chat. So the sweep leaves it alone however long ago Astrocyte let go of it, and the
/// runner learns that Astrocyte did by asking.
#[test]
fn pi_billing_keeps_a_served_journal_and_says_when_its_reader_is_done() {
    let rig = Rig::new();
    let launch = rig.launch("released", OWNER);
    rig.declare(&launch).unwrap();
    fs::write(dir(&launch).join(JOURNAL), b"journal").unwrap();
    let ready = |absent| rig.billing.reader_ready(&launch, absent).unwrap();
    // Its Pi may still write: no reader is done with it.
    assert!(!ready(true));
    assert!(!rig.billing.finish(&launch, AT).unwrap());
    assert!(!ready(false), "Astrocyte hasn't read it");
    assert!(ready(true), "nobody reads it");
    rig.write_ack(ACK);
    assert!(ready(false));

    assert_eq!(
        rig.billing.done(),
        [(dir(&launch).to_owned(), launch.session_ref.clone())]
    );
    // The runner still reads it.
    rig.billing.maintain(None, AT, false, &Default::default());
    assert!(dir(&launch).join(JOURNAL).exists());
    rig.billing.maintain(None, AT, false, &done(&rig.billing));
    assert!(!dir(&launch).exists());
    assert!(ready(false), "a deleted journal has no reader left");
}

/// Every folder of an ended session, as when the runner reads none of them any more.
fn done(billing: &Billing) -> std::collections::BTreeSet<PathBuf> {
    let folders = billing.done().into_iter();
    folders.map(|(folder, _)| folder).collect()
}

#[test]
fn a_chat_that_ends_after_the_sweep_looked_keeps_its_folder_until_the_next() {
    let rig = Rig::new();
    let launch = rig.launch("still-readable", OWNER);
    rig.declare(&launch).unwrap();
    fs::write(dir(&launch).join(JOURNAL), b"journal").unwrap();
    let looked = done(&rig.billing);
    rig.billing.finish(&launch, AT).unwrap();
    rig.billing.maintain(None, AT, true, &looked);
    assert!(dir(&launch).join(JOURNAL).exists());
    rig.billing.maintain(None, AT, true, &done(&rig.billing));
    assert!(!dir(&launch).exists());
}
