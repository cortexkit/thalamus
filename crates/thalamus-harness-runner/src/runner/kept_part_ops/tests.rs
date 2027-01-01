use super::*;
use crate::agent_streams::{door::SpawnIdentity, hash::digest_hex};
use crate::runner::{
    stand_in::{binding_as, fixture, owner, Fixture},
    store::{harness_content::ContentLocator, sealed_moves},
};
use serde_json::Value;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::sync::Semaphore;

const ONE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TWO: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const STRANGER: &str = "cccccccccccccccccccccccccccccccc";
const NATIVE: &[u8] = b"record";
const BOUND: Duration = Duration::from_secs(5);

struct Backup {
    lifetime: String,
    rows: Mutex<Vec<Value>>,
    catalog: watch::Sender<FragmentCapability>,
    hold_list: AtomicBool,
    fail_list: AtomicBool,
    /// Answer one listing late, with what it found when it was asked.
    late_list: AtomicBool,
    list_started: Notify,
    answer_list: Semaphore,
    reads: Semaphore,
    release: Semaphore,
}

impl Backup {
    fn new(lifetime: String) -> Arc<Self> {
        Arc::new(Self {
            lifetime,
            rows: Mutex::default(),
            catalog: watch::Sender::new(FragmentCapability::Unknown),
            hold_list: AtomicBool::new(false),
            fail_list: AtomicBool::new(false),
            late_list: AtomicBool::new(false),
            list_started: Notify::new(),
            answer_list: Semaphore::new(0),
            reads: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    fn spawn(&self, spawn: u64) {
        self.catalog
            .send_replace(FragmentCapability::Provided(SpawnIdentity {
                incarnation: "backup".into(),
                spawn,
            }));
    }

    fn row(&self, container: &str, part: &str, since: u64, readable: Value) {
        self.rows.lock().unwrap().push(json!({
            "sessionRef": container, "part": part, "lifetime": self.lifetime, "header": null,
            "start": 0, "end": NATIVE.len(), "digest": digest_hex(NATIVE),
            "missing":{"from": NATIVE.len(), "to":null}, "reason":"unproven_gap",
            "held_since_ms": since, "readable": readable,
        }));
    }
}

#[async_trait::async_trait]
impl Transport for Backup {
    fn fragment_capability(&self) -> FragmentCapability {
        self.catalog.borrow().clone()
    }

    async fn fragment_capability_changed(&self, seen: &FragmentCapability) {
        let _ = self
            .catalog
            .subscribe()
            .wait_for(|state| state != seen)
            .await;
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        match method {
            "session.fragments" => {
                if self.hold_list.load(Ordering::SeqCst) {
                    self.list_started.notify_one();
                    return std::future::pending().await;
                }
                if self.fail_list.load(Ordering::SeqCst) {
                    self.list_started.notify_one();
                    return Err(DoorError::new("unavailable", "busy"));
                }
                let rows = self.rows.lock().unwrap().clone();
                let offset = params["after"].as_u64().unwrap_or_default() as usize;
                let page = rows
                    .iter()
                    .skip(offset)
                    .take(1)
                    .cloned()
                    .collect::<Vec<_>>();
                let next = (offset + 1 < rows.len()).then_some(offset + 1);
                if self.late_list.swap(false, Ordering::SeqCst) {
                    self.list_started.notify_one();
                    self.answer_list.acquire().await.unwrap().forget();
                }
                Ok(json!({"nextAfter": next, "rows": page}))
            }
            "session.fragment_read" => {
                self.reads.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                Ok(json!({"fromOffset": 0, "endOffset": NATIVE.len(),
                    "streamEnd": NATIVE.len(), "bytes": crate::agent_streams::door::hex(NATIVE)}))
            }
            "session.fragment_drop" => {
                let mut rows = self.rows.lock().unwrap();
                let before = rows.len();
                rows.retain(|row| {
                    row["sessionRef"] != params["sessionRef"] || row["part"] != params["part"]
                });
                Ok(json!({"dropped": rows.len() < before}))
            }
            _ => panic!("unexpected call {method}"),
        }
    }
}

struct Writer(Arc<Mutex<Option<DoorError>>>);

#[async_trait::async_trait]
impl KeptPartFileService for Writer {
    async fn save(
        &self,
        files: &KeptParts<dyn Transport>,
        _: Head,
        part: HeldPart<'_>,
        _: bool,
    ) -> Result<SavedFile, DoorError> {
        let failure = self.0.lock().unwrap().take();
        if let Some(why) = failure {
            return Err(why);
        }
        files.save(part, "Test", false, |_, _, _, _| Ok(())).await
    }
}

struct Rig {
    f: Fixture,
    backup: Arc<Backup>,
    root: tempfile::TempDir,
    reference: String,
    failure: Arc<Mutex<Option<DoorError>>>,
}

impl Rig {
    async fn new() -> Self {
        Self::setup(true).await
    }

    async fn setup(with_native_locator: bool) -> Self {
        Self::setup_cache(with_native_locator, false).await
    }

    async fn setup_cache(with_native_locator: bool, broken_cache: bool) -> Self {
        let f = fixture();
        let reference = owner().session_ref().unwrap();
        tokio::time::timeout(BOUND, async {
            f.call(
                &owner(),
                ops::SESSION_SEND,
                json!({"prompt":"a chat", "send_id":"one"}),
            )
            .await
            .unwrap();
            f.handover_finished(&reference).await;
        })
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        if broken_cache {
            std::fs::write(root.path().join("kept-parts"), "not a directory").unwrap();
        }
        let backup = Backup::new(f.runner.session(&reference).unwrap().unwrap().incarnation());
        let failure = Arc::new(Mutex::new(None));
        f.runner.start_kept_parts(
            root.path(),
            Door::new(backup.clone()),
            Box::new(Writer(failure.clone())),
        );
        let rig = Self {
            f,
            backup,
            root,
            reference,
            failure,
        };
        if with_native_locator {
            rig.add_native_locator();
        }
        rig
    }

    fn add_native_locator(&self) {
        let mut record = self.f.runner.session(&self.reference).unwrap().unwrap();
        record.content = Some(ContentLocator::Opencode2 {
            session: "native".into(),
            server: "unused".into(),
        });
        self.f
            .runner
            .store
            .write(&self.reference, |tx| tx.put_session(&record, 1))
            .unwrap();
    }

    async fn call(&self, binding: &Binding, method: &str, value: Value) -> Result<Value, Refusal> {
        tokio::time::timeout(BOUND, self.f.call(binding, method, value))
            .await
            .unwrap()
    }

    async fn file(&self, part: &str) -> Result<Value, Refusal> {
        self.call(&owner(), ops::SESSION_KEPT_PART_FILE, json!({"part":part}))
            .await
    }

    async fn drop_part(&self, binding: &Binding, part: &str) -> Result<Value, Refusal> {
        self.call(binding, ops::SESSION_KEPT_PART_DROP, json!({"part":part}))
            .await
    }

    async fn ready(&self, part: &str) -> Value {
        tokio::time::timeout(BOUND, async {
            loop {
                let reply = self.file(part).await.unwrap();
                if reply["state"] == "ready" {
                    break reply;
                }
                assert_eq!(reply, json!({"state":"preparing","retry_after_ms":1000}));
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the part was never ready")
    }

    async fn read(
        &self,
        part: &str,
        sha: &Value,
        offset: u64,
        length: u64,
    ) -> Result<Value, Refusal> {
        self.call(
            &owner(),
            ops::SESSION_KEPT_PART_READ,
            json!({"part":part,"sha256":sha,"offset":offset,"length":length}),
        )
        .await
    }

    async fn wait_read(&self) {
        tokio::time::timeout(BOUND, self.backup.reads.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }

    async fn wait_count(&self, expected: u64) {
        tokio::time::timeout(BOUND, async {
            while self
                .f
                .runner
                .kept_part_count(&self.reference, &self.backup.lifetime)
                != expected
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the count did not refresh");
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.f.runner.stop_kept_parts();
    }
}

fn pinned() -> Value {
    let sample = cortexkit_role_llm_runner::vectors::file("kept-parts.json").unwrap();
    serde_json::from_str(
        &sample
            .replace("kp_example_1", ONE)
            .replace("kp_example_2", TWO),
    )
    .unwrap()
}

fn public_refusal(error: Refusal) -> Value {
    json!({"code":error.code, "detail":error.detail})
}

#[tokio::test]
async fn kept_parts_only_expose_the_admitted_chat_lifetime() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.row(&rig.reference, TWO, 2, json!(true));
    rig.backup.row(
        &container_ref(&rig.reference),
        STRANGER,
        3,
        json!({"code":"not_bound"}),
    );
    {
        let mut rows = rig.backup.rows.lock().unwrap();
        rows[1]["lifetime"] = json!("a-prior-incarnation");
        rows[2]["lifetime"] = Value::Null;
    }
    rig.backup.spawn(1);
    let list = rig
        .call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
        .await
        .unwrap();
    assert_eq!(list["parts"].as_array().unwrap().len(), 1);
    assert_eq!(list["parts"][0]["part"], ONE);
    rig.wait_count(1).await;
    for part in [TWO, STRANGER] {
        assert_eq!(
            rig.file(part).await.unwrap_err().code,
            errors::KEPT_PART_GONE
        );
        assert_eq!(
            rig.read(part, &json!("00"), 0, 1).await.unwrap_err().code,
            errors::KEPT_PART_GONE
        );
        assert_eq!(
            rig.drop_part(&owner(), part).await.unwrap(),
            json!({"dropped":false})
        );
    }
    assert_eq!(rig.backup.rows.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn kept_part_save_cannot_publish_across_a_chat_lifetime_change() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    assert_eq!(rig.file(ONE).await.unwrap()["state"], "preparing");
    rig.wait_read().await;
    let mut record = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    record.incarnation = "replacement-lifetime".into();
    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    rig.backup.release.add_permits(1);
    let service = rig.f.runner.kept_parts.get().unwrap();
    let _slot = tokio::time::timeout(BOUND, service.slot.lock())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_dir(rig.root.path().join("kept-parts"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        rig.file(ONE).await.unwrap_err().code,
        errors::KEPT_PART_GONE
    );
}

#[tokio::test]
async fn kept_part_cache_failure_does_not_stop_chats_and_next_use_retries() {
    let rig = Rig::setup_cache(false, true).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    assert!(rig
        .call(&owner(), ops::SESSION_HEAD, json!({}))
        .await
        .is_ok());
    rig.add_native_locator();
    assert_eq!(rig.file(ONE).await.unwrap_err().code, errors::TRANSIENT);
    std::fs::remove_file(rig.root.path().join("kept-parts")).unwrap();
    rig.backup.release.add_permits(1);
    assert_eq!(rig.ready(ONE).await["state"], "ready");
}

#[tokio::test]
async fn kept_part_deleted_chat_answers_gone_after_admission_and_validation() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    rig.backup.release.add_permits(1);
    let ready = rig.ready(ONE).await;
    let mut record = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    record.readers = Some(vec!["callosum".into()]);
    rig.f.runner.retire(&rig.reference, &mut record, 1).unwrap();
    let wanted = json!({"code": errors::KEPT_PART_GONE, "detail":{"part":ONE}});
    assert_eq!(public_refusal(rig.file(ONE).await.unwrap_err()), wanted);
    assert_eq!(
        public_refusal(rig.read(ONE, &ready["sha256"], 0, 1).await.unwrap_err()),
        wanted
    );
    assert_eq!(
        rig.read(ONE, &ready["sha256"], 0, 131_073)
            .await
            .unwrap_err()
            .code,
        errors::INVALID_PARAMS
    );
    let stranger = binding_as("not-a-reader");
    assert_eq!(
        rig.call(&stranger, ops::SESSION_KEPT_PART_FILE, json!({"part":ONE}))
            .await
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
}

#[tokio::test]
async fn kept_part_answers_and_refusals_match_the_contract_vectors() {
    let rig = Rig::new().await;
    let sample = pinned();
    let mut list = sample["list"]["answer"].clone();
    for (part, container) in [
        (0, rig.reference.clone()),
        (1, container_ref(&rig.reference)),
    ] {
        let expected = &mut list["parts"][part];
        expected["bytes"] = json!(NATIVE.len());
        let readable = if part == 0 {
            json!(true)
        } else {
            json!({"code":expected["code"]})
        };
        rig.backup.row(
            &container,
            expected["part"].as_str().unwrap(),
            expected["kept_since_ms"].as_u64().unwrap(),
            readable,
        );
    }
    rig.backup
        .row(&container_ref(&rig.reference), ONE, 999, json!(true));
    rig.backup.row("other-chat", STRANGER, 0, json!(true));
    rig.backup.spawn(1);
    assert_eq!(
        rig.call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap(),
        list
    );
    let refusals = &sample["refusals"];
    assert_eq!(
        public_refusal(rig.file(TWO).await.unwrap_err()),
        refusals[1]
    );
    assert_eq!(
        public_refusal(rig.read(ONE, &json!("00"), 0, 0).await.unwrap_err()),
        refusals[2]
    );
    *rig.failure.lock().unwrap() = Some(DoorError {
        code: "storage_full".into(),
        message: "disk full".into(),
        detail: Some(json!({"needed_bytes":1468006,"available_bytes":400000})),
    });
    assert_eq!(rig.file(ONE).await.unwrap(), sample["file"]["preparing"]);
    let failure = tokio::time::timeout(BOUND, async {
        loop {
            if let Err(why) = rig.file(ONE).await {
                break why;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(public_refusal(failure), refusals[4]);
    rig.backup.release.add_permits(1);
    let ready = rig.ready(ONE).await;
    let path = std::fs::read_dir(rig.root.path().join("kept-parts"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let body = std::fs::read(path).unwrap();
    let expected = json!({"state":"ready","size":body.len(),"sha256":digest_hex(&body),"name":format!("earlier-messages-{ONE}.md")});
    assert_eq!(ready, expected);
    assert_eq!(
        rig.read(ONE, &ready["sha256"], 0, 131_072).await.unwrap(),
        json!({"data":STANDARD.encode(&body),"size":body.len()})
    );
    assert_eq!(
        public_refusal(rig.read(ONE, &json!("00"), 0, 1).await.unwrap_err()),
        refusals[3]
    );
    assert_eq!(
        rig.drop_part(&owner(), ONE).await.unwrap(),
        sample["drop"]["answer"]
    );
    assert_eq!(
        rig.drop_part(&owner(), ONE).await.unwrap(),
        json!({"dropped":false})
    );
    assert_eq!(
        public_refusal(rig.file(ONE).await.unwrap_err()),
        refusals[0]
    );
    assert!(rig
        .backup
        .rows
        .lock()
        .unwrap()
        .iter()
        .any(|row| row["part"] == STRANGER));
}

#[tokio::test]
async fn kept_part_reads_and_drop_reuse_read_and_owner_admission() {
    let rig = Rig::new().await;
    let mut session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    session.readers = Some(vec!["callosum".into(), "occipital".into()]);
    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&session, 2))
        .unwrap();
    rig.backup.row(&rig.reference, ONE, 0, json!(true));
    rig.backup.row(&rig.reference, TWO, 0, json!(true));
    rig.backup.spawn(1);
    let mut stranger = binding_as("not-a-reader");
    stranger.person_app = true;
    for (method, params) in [
        (ops::SESSION_KEPT_PARTS, json!({})),
        (ops::SESSION_KEPT_PART_FILE, json!({"part":ONE})),
        (
            ops::SESSION_KEPT_PART_READ,
            json!({"part":ONE,"sha256":"00","offset":0,"length":1}),
        ),
        (ops::SESSION_KEPT_PART_DROP, json!({"part":ONE})),
    ] {
        assert_eq!(
            rig.call(&stranger, method, params).await.unwrap_err().code,
            errors::SCOPE_OWNER_MISMATCH
        );
    }
    let reader = binding_as("occipital");
    assert_eq!(
        rig.call(&reader, ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap()["parts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        rig.drop_part(&reader, ONE).await.unwrap_err().code,
        errors::SCOPE_OWNER_MISMATCH
    );
    let mut operator = owner();
    operator.principal = Some(subc_protocol::Principal::Direct);
    assert_eq!(
        rig.drop_part(&operator, ONE).await.unwrap_err().code,
        errors::SCOPE_OWNER_MISMATCH
    );
    operator.person_app = true;
    assert_eq!(
        rig.drop_part(&operator, ONE).await.unwrap(),
        json!({"dropped":true})
    );
    let mut device = binding_as("callosum");
    device.person_app = true;
    assert_eq!(
        rig.drop_part(&device, TWO).await.unwrap(),
        json!({"dropped":true})
    );
}

#[tokio::test]
async fn kept_parts_of_a_left_session_answer_without_its_head_or_history() {
    let rig = Rig::new().await;
    let gate = &rig.f.runner.store.cuts.gate;
    let reservation = gate
        .reserve("test-cut", &[&rig.reference])
        .unwrap_or_else(|_| panic!("the session could not be frozen for the move"));
    rig.f
        .store
        .with_conn_fenced(|tx| {
            sealed_moves::begin(tx, "test-cut", "test-move", &rig.reference)?;
            sealed_moves::mark_left(tx, "test-cut", 7)
        })
        .unwrap();
    reservation.committed();
    rig.backup.row(&rig.reference, ONE, 0, json!(true));
    rig.backup.spawn(1);
    for method in [ops::SESSION_HEAD, ops::SESSION_READ] {
        assert_eq!(
            rig.call(&owner(), method, json!({}))
                .await
                .unwrap_err()
                .code,
            errors::SESSION_LEFT
        );
    }
    assert_eq!(
        rig.call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap()["parts"][0]["part"],
        ONE
    );
    rig.backup.release.add_permits(1);
    let ready = rig.ready(ONE).await;
    assert_eq!(
        rig.read(ONE, &ready["sha256"], 0, 4).await.unwrap()["data"],
        "IyBFYQ=="
    );
    assert_eq!(
        rig.drop_part(&owner(), ONE).await.unwrap(),
        json!({"dropped":true})
    );
}

#[tokio::test]
async fn kept_part_count_on_head_never_waits_for_backup_and_refreshes_on_spawn_and_drop() {
    // The head and the count have no need to open a native transcript.
    let rig = Rig::setup(false).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.hold_list.store(true, Ordering::SeqCst);
    rig.backup.spawn(1);
    tokio::time::timeout(BOUND, rig.backup.list_started.notified())
        .await
        .unwrap();
    assert!(rig
        .call(&owner(), ops::SESSION_HEAD, json!({}))
        .await
        .unwrap()
        .get("kept_parts")
        .is_none());
    rig.backup.hold_list.store(false, Ordering::SeqCst);
    rig.backup.spawn(2);
    rig.wait_count(1).await;
    assert_eq!(
        rig.call(&owner(), ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["kept_parts"],
        1
    );
    rig.backup
        .row(&container_ref(&rig.reference), TWO, 2, json!(true));
    rig.backup.spawn(3);
    rig.wait_count(2).await;
    assert_eq!(
        rig.call(&owner(), ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["kept_parts"],
        2
    );
    rig.drop_part(&owner(), TWO).await.unwrap();
    rig.wait_count(1).await;
    assert_eq!(
        rig.call(&owner(), ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["kept_parts"],
        1
    );
    rig.backup.catalog.send_replace(FragmentCapability::Absent);
    assert_eq!(
        rig.call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap(),
        json!({"parts":[]})
    );
    assert!(rig
        .call(&owner(), ops::SESSION_HEAD, json!({}))
        .await
        .unwrap()
        .get("kept_parts")
        .is_none());
    rig.backup.catalog.send_replace(FragmentCapability::Unknown);
    assert_eq!(
        rig.call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap_err()
            .code,
        errors::TRANSIENT
    );
}

/// Nobody lists the parts of a chat whose head names none, so a failed count would stay.
#[tokio::test]
async fn kept_part_count_is_made_up_for_when_backup_gave_no_list() {
    let rig = Rig::setup(false).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.fail_list.store(true, Ordering::SeqCst);
    rig.backup.spawn(1);
    rig.backup.list_started.notified().await;
    rig.backup.fail_list.store(false, Ordering::SeqCst);
    tokio::time::pause();
    tokio::time::sleep(LIST_AGAIN + Duration::from_secs(1)).await;
    tokio::time::resume();
    rig.wait_count(1).await;
}

/// While a chat's stream changes its name, Engram can hold one part under both.
#[tokio::test]
async fn kept_part_under_both_names_counts_once() {
    let rig = Rig::setup(false).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup
        .row(&container_ref(&rig.reference), ONE, 1, json!(true));
    rig.backup
        .row(&container_ref(&rig.reference), TWO, 2, json!(true));
    rig.backup.spawn(1);
    rig.wait_count(2).await;
}

#[tokio::test]
async fn kept_part_count_ignores_a_listing_from_before_a_drop() {
    let rig = Rig::setup(false).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.late_list.store(true, Ordering::SeqCst);
    rig.backup.spawn(1);
    let asked = || tokio::time::timeout(BOUND, rig.backup.list_started.notified());
    asked().await.unwrap();
    assert_eq!(
        rig.drop_part(&owner(), ONE).await.unwrap(),
        json!({"dropped":true})
    );
    // The listing after the late one never ends, so nothing corrects a wrong count.
    rig.backup.hold_list.store(true, Ordering::SeqCst);
    rig.backup.answer_list.add_permits(1);
    asked().await.unwrap();
    rig.wait_count(0).await;
}

#[tokio::test]
async fn kept_part_count_rechecks_a_successful_scan_and_refreshes_on_list_mismatch() {
    let rig = Rig::setup(false).await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    rig.wait_count(1).await;
    rig.backup.row(&rig.reference, TWO, 2, json!(true));
    tokio::time::pause();
    tokio::time::sleep(REFRESH_COUNTS + Duration::from_secs(1)).await;
    tokio::time::resume();
    rig.wait_count(2).await;
    rig.backup.rows.lock().unwrap().clear();
    assert_eq!(
        rig.call(&owner(), ops::SESSION_KEPT_PARTS, json!({}))
            .await
            .unwrap(),
        json!({"parts":[]})
    );
    rig.wait_count(0).await;
}

#[tokio::test]
async fn kept_part_download_ends_transient_when_engram_is_replaced() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    assert_eq!(rig.file(ONE).await.unwrap()["state"], "preparing");
    rig.wait_read().await;
    rig.backup.spawn(2);
    let service = rig.f.runner.kept_parts.get().unwrap();
    let _slot = tokio::time::timeout(BOUND, service.slot.lock())
        .await
        .unwrap();
    assert_eq!(rig.file(ONE).await.unwrap_err().code, errors::TRANSIENT);
    assert_eq!(
        std::fs::read_dir(rig.root.path().join("kept-parts"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn kept_part_work_is_single_per_part_and_waits_in_one_lane() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.row(&rig.reference, TWO, 2, json!(true));
    rig.backup.spawn(1);
    let (a, b) = tokio::join!(rig.file(ONE), rig.file(ONE));
    let preparing = json!({"state":"preparing","retry_after_ms":1000});
    assert_eq!(a.unwrap(), preparing);
    assert_eq!(b.unwrap(), preparing);
    rig.wait_read().await;
    assert_eq!(rig.file(TWO).await.unwrap(), preparing);

    // Both calls have answered while the first writer still holds the lane.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), rig.backup.reads.acquire())
            .await
            .is_err()
    );
    rig.backup.release.add_permits(1);
    rig.ready(ONE).await;
    rig.wait_read().await;
    rig.backup.release.add_permits(1);
    rig.ready(TWO).await;
    assert_eq!(rig.backup.reads.available_permits(), 0);
}

#[tokio::test]
async fn kept_part_drop_during_download_ends_the_work_and_leaves_no_file() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    assert_eq!(rig.file(ONE).await.unwrap()["state"], "preparing");
    rig.wait_read().await;
    assert_eq!(
        rig.drop_part(&owner(), ONE).await.unwrap(),
        json!({"dropped":true})
    );
    assert_eq!(
        public_refusal(rig.file(ONE).await.unwrap_err()),
        pinned()["refusals"][0]
    );
    rig.backup.release.add_permits(1);
    let service = rig.f.runner.kept_parts.get().unwrap();
    let _slot = tokio::time::timeout(BOUND, service.slot.lock())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_dir(rig.root.path().join("kept-parts"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn kept_part_read_checks_length_offset_digest_and_exact_eof() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    rig.backup.release.add_permits(1);
    let ready = rig.ready(ONE).await;
    let size = ready["size"].as_u64().unwrap();
    let sha = &ready["sha256"];
    for (offset, length, field) in [(0, 131_073, "length"), (size + 1, 1, "offset")] {
        assert_eq!(
            public_refusal(rig.read(ONE, sha, offset, length).await.unwrap_err()),
            json!({"code":"invalid_params","detail":{"field":field}})
        );
    }
    assert_eq!(
        public_refusal(rig.read(ONE, &json!("00"), 0, 1).await.unwrap_err()),
        pinned()["refusals"][3]
    );
    assert_eq!(
        rig.read(ONE, sha, size, 1).await.unwrap(),
        json!({"data":"","size":size})
    );
}

#[tokio::test]
async fn kept_part_module_stop_aborts_an_unfinished_file() {
    let rig = Rig::new().await;
    rig.backup.row(&rig.reference, ONE, 1, json!(true));
    rig.backup.spawn(1);
    assert_eq!(rig.file(ONE).await.unwrap()["state"], "preparing");
    rig.wait_read().await;
    rig.f.runner.stop_kept_parts();
    let service = rig.f.runner.kept_parts.get().unwrap();
    let _slot = tokio::time::timeout(BOUND, service.slot.lock())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_dir(rig.root.path().join("kept-parts"))
            .unwrap()
            .count(),
        0
    );
}
