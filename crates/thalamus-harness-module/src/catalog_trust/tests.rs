use super::*;
use crate::compaction::client::{Error as TransportError, Transport};
use fusiform_protocol::{CatalogTrustFormat, StatusResponse};
use serde_json::{json, Value};
use std::sync::atomic::AtomicUsize;

const ID: &str = "0123456789abcdef0123456789abcdef";
const OTHER: &str = "123456789abcdef0123456789abcdef0";
const WITHDRAWN: &str = "23456789abcdef0123456789abcdef01";

pub(crate) fn trust(state: CatalogTrustState, id: &str, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: id.into(),
        since_ms,
        key_list_seq: 0,
        reason: String::new(),
    }
}

pub(crate) fn verified(id: &str) -> CatalogTrust {
    trust(CatalogTrustState::Verified, id, 1)
}

pub(crate) fn withdrawn() -> CatalogTrust {
    trust(CatalogTrustState::Withdrawn, WITHDRAWN, 1)
}

/// Replace the trust file of the data folder `root` a test uses, as Model Catalog does.
pub(crate) fn write_file(root: &Path, content: &[u8]) {
    let file = trust_file(root).unwrap();
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let next = file.with_extension("next");
    std::fs::write(&next, content).unwrap();
    std::fs::rename(next, file).unwrap();
}

pub(crate) fn write_trust(root: &Path, trust: &CatalogTrust) {
    write_file(root, &serde_json::to_vec(trust).unwrap());
}

/// A second period of trust starts on `root`: its facts are saved and installed, as the
/// catalog refresh does once Model Catalog names the new id.
pub(crate) fn recover(
    root: &Path,
    compat: &crate::holder_launch::compat::Compat,
    config: Arc<crate::config::LaunchConfig>,
    version: i64,
    id: &str,
) -> crate::model_facts::Paths {
    let paths = crate::model_facts::publish_trusted_version(root, version, true, Some(id));
    recover_with(root, compat, config, id, paths)
}

/// [`recover`] with the model facts `paths`, published for the trust period `id`.
pub(crate) fn recover_with(
    root: &Path,
    compat: &crate::holder_launch::compat::Compat,
    config: Arc<crate::config::LaunchConfig>,
    id: &str,
    paths: crate::model_facts::Paths,
) -> crate::model_facts::Paths {
    write_trust(root, &verified(id));
    // A rig that names a commit of its own keeps it: a build with local changes has none,
    // and couldn't adopt the Pi it launches next.
    match compat.source.clone() {
        Some(source) => compat.install_model_paths(
            crate::holder_launch::compat::Source { config, ..source },
            paths.clone(),
        ),
        None => compat.update_model_paths(root, config, paths.clone()),
    }
    compat.trust.expire();
    paths
}

fn remove_file(root: &Path) {
    std::fs::remove_file(trust_file(root).unwrap()).unwrap();
}

/// Model Catalog as far as a status question goes: what it answers now, or no answer.
#[derive(Default)]
pub(crate) struct Fusiform {
    pub(crate) trust: Mutex<Option<Option<CatalogTrust>>>,
    pub(crate) asked: AtomicUsize,
}

#[async_trait::async_trait]
impl Transport for Fusiform {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["name"], "catalog.status");
        self.asked.fetch_add(1, Ordering::SeqCst);
        let trust = self.trust.lock().unwrap().clone();
        let trust = trust.ok_or(TransportError::Unavailable)?;
        let mut status: Value =
            serde_json::from_slice(include_bytes!("test-vectors/verified-status.json")).unwrap();
        match trust {
            Some(trust) => {
                status["trust"] = serde_json::to_value(trust).unwrap();
                status["trust"]["proof_pending"] = json!(false);
            }
            None => {
                status.as_object_mut().unwrap().remove("trust");
            }
        }
        Ok(serde_json::to_vec(&status).unwrap())
    }
}

/// A start of the module on `root`, with Model Catalog reachable through `fusiform`.
fn start(root: &Path, fusiform: &Arc<Fusiform>) -> (Arc<Checker>, Arc<Catalog>) {
    let checker = Checker::open(root);
    checker.own_marker();
    let catalog = Catalog::new(fusiform.clone());
    checker.attach(&catalog);
    catalog.set_trust(checker.clone());
    (checker, catalog)
}

fn data(id: Option<&str>) -> Held {
    Held::Data(id.map(str::to_owned))
}

/// What each state of the file allows, for a program with no catalog data and for data
/// read under the current id, another id and none. Model Catalog answers nothing. Then
/// the same after this computer saw a withdrawal: only a verified file ends it.
#[tokio::test]
async fn each_state_of_the_file_allows_only_what_is_current() {
    use TrustRefusal::{Changed, Unchecked, Withdrawn};
    const OK: Result<(), TrustRefusal> = Ok(());
    type Expected = [Result<(), TrustRefusal>; 4];
    let json = |trust: &CatalogTrust| Some(serde_json::to_vec(trust).unwrap());
    let mut unknown_state = serde_json::to_value(verified(ID)).unwrap();
    unknown_state["state"] = json!("paused");
    let mut unknown_format = serde_json::to_value(verified(ID)).unwrap();
    unknown_format["format"] = json!("cortexkit-catalog-trust/v2");
    let refused = |why| [Err(why); 4];
    let cases: Vec<(&str, Option<Vec<u8>>, Expected, Expected)> = vec![
        (
            "verified since the upgrade",
            json(&trust(CatalogTrustState::Verified, ID, 0)),
            [OK, OK, Err(Changed), OK],
            [OK, OK, Err(Changed), OK],
        ),
        (
            "verified after a change",
            json(&verified(ID)),
            [OK, OK, Err(Changed), Err(Changed)],
            [OK, OK, Err(Changed), Err(Changed)],
        ),
        (
            "withdrawn",
            json(&withdrawn()),
            refused(Withdrawn),
            refused(Withdrawn),
        ),
        (
            "first release pending",
            json(&trust(CatalogTrustState::FirstReleasePending, ID, 0)),
            [OK, Err(Changed), Err(Changed), OK],
            refused(Withdrawn),
        ),
        // Nobody ever published a trust object here, so nothing without an id is touched.
        (
            "missing",
            None,
            [OK, Err(Changed), Err(Changed), OK],
            refused(Withdrawn),
        ),
        (
            "damaged",
            Some(b"{\"format\":".to_vec()),
            refused(Unchecked),
            refused(Withdrawn),
        ),
        (
            "unknown state",
            Some(unknown_state.to_string().into_bytes()),
            refused(Unchecked),
            refused(Withdrawn),
        ),
        (
            "unknown format",
            Some(unknown_format.to_string().into_bytes()),
            refused(Unchecked),
            refused(Withdrawn),
        ),
    ];
    for (name, file, fresh, after_withdrawal) in cases {
        for (seen, expected) in [(false, fresh), (true, after_withdrawal)] {
            let root = tempfile::tempdir().unwrap();
            let (checker, _catalog) = start(root.path(), &Arc::default());
            if seen {
                write_trust(root.path(), &withdrawn());
                assert_eq!(checker.check(&data(Some(ID))).await, Err(Withdrawn));
                remove_file(root.path());
            }
            if let Some(file) = &file {
                write_file(root.path(), file);
            }
            checker.expire();
            let held = [
                Held::NoCatalogData,
                data(Some(ID)),
                data(Some(OTHER)),
                data(None),
            ];
            for (held, expected) in held.iter().zip(expected) {
                assert_eq!(
                    checker.check(held).await,
                    expected,
                    "{name}, withdrawal seen: {seen}, {held:?}"
                );
                assert_eq!(
                    checker.local().check(held),
                    expected,
                    "{name}, without asking, withdrawal seen: {seen}, {held:?}"
                );
            }
        }
    }
}

/// A withdrawal that came while this module was stopped stops it at its next start from
/// the file alone, and still does once the file is gone. A verified catalog with a new id
/// ends it, for data read under that id only.
#[tokio::test]
async fn a_withdrawal_holds_across_restarts_and_a_lost_file_until_a_new_id() {
    let root = tempfile::tempdir().unwrap();
    let down = Arc::<Fusiform>::default();
    write_trust(root.path(), &verified(ID));
    {
        let (checker, _catalog) = start(root.path(), &down);
        assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    }
    write_trust(root.path(), &withdrawn());
    {
        let (checker, _catalog) = start(root.path(), &down);
        assert_eq!(
            checker.check(&data(Some(ID))).await,
            Err(TrustRefusal::Withdrawn)
        );
    }
    remove_file(root.path());
    {
        let (checker, _catalog) = start(root.path(), &down);
        assert_eq!(
            checker.check(&data(Some(ID))).await,
            Err(TrustRefusal::Withdrawn)
        );
    }
    // The file from before the withdrawal, put back from a copy: its id was replaced.
    write_trust(root.path(), &verified(ID));
    {
        let (checker, _catalog) = start(root.path(), &down);
        assert_eq!(
            checker.check(&data(Some(ID))).await,
            Err(TrustRefusal::Withdrawn)
        );
    }
    write_trust(root.path(), &verified(OTHER));
    let (checker, _catalog) = start(root.path(), &down);
    assert_eq!(checker.check(&data(Some(OTHER))).await, Ok(()));
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Changed)
    );
}

/// Without the file, one status answer decides until the next poll. A Model Catalog that
/// has no trust object allows everything, one that doesn't answer allows only a computer
/// that never saw such an object.
#[tokio::test]
async fn a_missing_file_leaves_the_decision_to_one_status_answer() {
    let root = tempfile::tempdir().unwrap();
    let fusiform = Arc::<Fusiform>::default();
    *fusiform.trust.lock().unwrap() = Some(Some(verified(ID)));
    let (checker, _catalog) = start(root.path(), &fusiform);
    for _ in 0..3 {
        assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
        assert_eq!(
            checker.check(&data(Some(OTHER))).await,
            Err(TrustRefusal::Changed)
        );
    }
    assert_eq!(fusiform.asked.load(Ordering::SeqCst), 1);

    // The next start finds Model Catalog down, and knows a trust object was seen here.
    *fusiform.trust.lock().unwrap() = None;
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Unchecked)
    );
    // An older one answers: it can't have withdrawn anything, but it doesn't serve the
    // catalog an id names either.
    *fusiform.trust.lock().unwrap() = Some(None);
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(checker.check(&Held::NoCatalogData).await, Ok(()));
    assert_eq!(checker.check(&data(None)).await, Ok(()));
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Changed)
    );
}

/// A trust id can lose its record: an older Model Catalog took over and serves none.
#[tokio::test]
async fn an_id_is_replaced_when_an_older_model_catalog_took_over() {
    let root = tempfile::tempdir().unwrap();
    let fusiform = Arc::<Fusiform>::default();
    write_trust(root.path(), &verified(ID));
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    remove_file(root.path());
    *fusiform.trust.lock().unwrap() = Some(None);
    checker.expire();
    only_work_with_an_id_stops(&checker).await;
}

/// Or Model Catalog's store was reset, so it waits for a first release again.
#[tokio::test]
async fn an_id_is_replaced_when_a_first_release_is_pending_again() {
    let root = tempfile::tempdir().unwrap();
    write_trust(root.path(), &verified(ID));
    let (checker, _catalog) = start(root.path(), &Arc::default());
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    let pending = trust(CatalogTrustState::FirstReleasePending, OTHER, 1);
    write_trust(root.path(), &pending);
    checker.expire();
    only_work_with_an_id_stops(&checker).await;
}

async fn only_work_with_an_id_stops(checker: &Checker) {
    let refusal = checker.check(&data(Some(ID))).await.unwrap_err();
    let error = refusal.run_error();
    assert_eq!(error.provider_code, "catalog_withdrawn");
    assert_eq!(error.cause.as_deref(), Some("model_list_replaced"));
    assert_eq!(checker.check(&data(None)).await, Ok(()));
    assert_eq!(checker.check(&Held::NoCatalogData).await, Ok(()));
}

/// Model Catalog's own answer stands in for a file that can't be read, as for a missing
/// one.
#[tokio::test]
async fn a_damaged_file_leaves_the_decision_to_a_status_answer() {
    let root = tempfile::tempdir().unwrap();
    let fusiform = Arc::<Fusiform>::default();
    write_file(root.path(), b"{");
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(
        checker.check(&data(None)).await,
        Err(TrustRefusal::Unchecked)
    );
    *fusiform.trust.lock().unwrap() = Some(Some(verified(ID)));
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    *fusiform.trust.lock().unwrap() = Some(Some(withdrawn()));
    let (checker, _catalog) = start(root.path(), &fusiform);
    checker.ask().await;
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Withdrawn)
    );
}

/// A file that is missing or cut short because it is just being replaced is read again
/// before Model Catalog is asked.
#[tokio::test]
async fn a_file_in_the_middle_of_a_replacement_is_read_again() {
    for damaged in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let fusiform = Arc::<Fusiform>::default();
        if damaged {
            write_file(root.path(), b"{");
        }
        let (checker, _catalog) = start(root.path(), &fusiform);
        let replaced = async {
            tokio::time::sleep(SETTLE_STEP * 2).await;
            write_trust(root.path(), &verified(ID));
        };
        let held = data(Some(ID));
        let (checked, ()) = tokio::join!(checker.check(&held), replaced);
        assert_eq!(checked, Ok(()));
        assert_eq!(fusiform.asked.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn an_older_model_catalog_does_not_end_a_withdrawal() {
    let root = tempfile::tempdir().unwrap();
    let fusiform = Arc::<Fusiform>::default();
    *fusiform.trust.lock().unwrap() = Some(Some(withdrawn()));
    let (checker, catalog) = start(root.path(), &fusiform);
    catalog.status().await;
    assert_eq!(checker.local(), State::Withdrawn);
    *fusiform.trust.lock().unwrap() = Some(None);
    catalog.status().await;
    assert_eq!(checker.state().await, State::Withdrawn);
    *fusiform.trust.lock().unwrap() = Some(Some(verified(OTHER)));
    catalog.status().await;
    assert_eq!(checker.check(&data(Some(OTHER))).await, Ok(()));
}

/// A status answer that was on its way when the withdrawal was seen says what was true
/// before it, so it doesn't end it. The answer to a later question does.
#[tokio::test]
async fn an_answer_older_than_the_withdrawal_does_not_end_it() {
    let root = tempfile::tempdir().unwrap();
    let (checker, _catalog) = start(root.path(), &Arc::default());
    let asked = Instant::now();
    checker.status_answered(asked, Some(&withdrawn()));
    checker.status_answered(asked, Some(&verified(ID)));
    assert_eq!(checker.local(), State::Withdrawn);
    checker.status_answered(Instant::now(), Some(&verified(ID)));
    assert_eq!(checker.local(), State::Known(verified(ID)));
}

/// A status answer from before a recovery must not count again once the recovered file is
/// lost.
#[tokio::test]
async fn an_answer_the_file_contradicted_does_not_come_back() {
    let root = tempfile::tempdir().unwrap();
    let (checker, _catalog) = start(root.path(), &Arc::default());
    checker.status_answered(Instant::now(), Some(&verified(ID)));
    write_trust(root.path(), &verified(OTHER));
    checker.expire();
    assert_eq!(checker.local(), State::Known(verified(OTHER)));
    remove_file(root.path());
    checker.expire();
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Unchecked)
    );
}

/// A refused catalog read is enough, also when Model Catalog answers nothing after it.
#[tokio::test]
async fn a_refused_read_counts_as_a_withdrawal_and_is_kept() {
    struct Refusing;
    #[async_trait::async_trait]
    impl Transport for Refusing {
        async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
            let request: Value = serde_json::from_slice(&body).unwrap();
            if request["name"] != "catalog.get" {
                return Err(TransportError::Unavailable);
            }
            let refusal: Value =
                serde_json::from_slice(include_bytes!("test-vectors/withdrawn-catalog-get.json"))
                    .unwrap();
            Err(TransportError::Refused {
                code: refusal["code"].as_str().unwrap().into(),
                message: refusal["message"].as_str().unwrap().into(),
                detail: None,
            })
        }
    }
    let root = tempfile::tempdir().unwrap();
    let checker = Checker::open(root.path());
    checker.own_marker();
    let catalog = Catalog::new(Arc::new(Refusing));
    checker.attach(&catalog);
    catalog.set_trust(checker.clone());
    assert!(catalog.get(json!({})).await.is_none());
    assert_eq!(checker.local(), State::Withdrawn);
    assert_eq!(Checker::open(root.path()).local(), State::Withdrawn);
}

/// One read serves every check for a second. After that the file is read again before the
/// answer is given.
#[tokio::test]
async fn a_read_is_reused_for_a_second_and_then_repeated() {
    let root = tempfile::tempdir().unwrap();
    let (checker, _catalog) = start(root.path(), &Arc::default());
    write_trust(root.path(), &verified(ID));
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    let read_at = checker.inner().file.as_ref().unwrap().0;
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
    assert_eq!(checker.inner().file.as_ref().unwrap().0, read_at);
    write_trust(root.path(), &withdrawn());
    let before = read_at
        .checked_sub(REUSE + Duration::from_millis(1))
        .unwrap();
    checker.inner().file.as_mut().unwrap().0 = before;
    assert_eq!(
        checker.check(&data(Some(ID))).await,
        Err(TrustRefusal::Withdrawn)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn the_marker_is_private_and_written_only_when_it_changes() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let root = tempfile::tempdir().unwrap();
    let marker = crate::model_facts::folder(root.path()).join(MARKER);
    write_trust(root.path(), &withdrawn());
    // A tool that only looks at a data folder writes nothing into it.
    assert_eq!(Checker::open(root.path()).local(), State::Withdrawn);
    assert!(!marker.exists());
    let (checker, _catalog) = start(root.path(), &Arc::default());
    assert_eq!(checker.local(), State::Withdrawn);
    let written = std::fs::metadata(&marker).unwrap();
    assert_eq!(written.permissions().mode() & 0o777, 0o600);
    for _ in 0..3 {
        checker.expire();
        checker.local();
    }
    // Each write replaces the file, so an unchanged inode means no write.
    assert_eq!(std::fs::metadata(&marker).unwrap().ino(), written.ino());
}

/// A marker that can't be read says an object was seen, but not which: only a verified
/// object may be believed over it.
#[tokio::test]
async fn a_damaged_marker_allows_nothing_until_a_catalog_is_verified() {
    let root = tempfile::tempdir().unwrap();
    let dir = crate::model_facts::prepare(&crate::model_facts::folder(root.path())).unwrap();
    std::fs::write(dir.join(MARKER), b"{").unwrap();
    let fusiform = Arc::<Fusiform>::default();
    *fusiform.trust.lock().unwrap() = Some(None);
    let (checker, _catalog) = start(root.path(), &fusiform);
    assert_eq!(
        checker.check(&Held::NoCatalogData).await,
        Err(TrustRefusal::Unchecked)
    );
    write_trust(root.path(), &verified(ID));
    checker.expire();
    assert_eq!(checker.check(&data(Some(ID))).await, Ok(()));
}

/// The recorded files and status answers of Model Catalog decode, and each file agrees
/// with its status answer.
#[test]
fn the_recorded_samples_say_what_their_names_say() {
    use sha2::{Digest, Sha256};
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/catalog_trust/test-vectors");
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 16);
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sum, "{name}");
    }
    let status = |name: &str| -> CatalogTrust {
        let bytes = std::fs::read(dir.join(format!("{name}-status.json"))).unwrap();
        let status: StatusResponse = serde_json::from_slice(&bytes).unwrap();
        status.trust.unwrap().trust
    };
    use CatalogTrustState::*;
    for (name, state) in [
        ("verified", Verified),
        ("withdrawn", Withdrawn),
        ("first-release-pending", FirstReleasePending),
        ("recovered", Verified),
        ("upgraded", Verified),
    ] {
        let file = read_catalog_trust(&dir.join(format!("{name}-file.json"))).unwrap();
        assert_eq!(file.state, state, "{name}");
        assert_eq!(file, status(name), "{name}");
    }
    let upgraded = read_catalog_trust(&dir.join("upgraded-file.json")).unwrap();
    assert_eq!(State::Known(upgraded).check(&data(None)), Ok(()));
}
