//! The preflight's store checks, and its holder checks against real holders whose host is a
//! sleeping stand-in.

use super::*;

#[test]
fn preflight_health_cause_distinguishes_store_age_and_unknown_holder_state() {
    use crate::causes::HarnessCause as Cause;
    for (store, incompatible_holder, expected) in [
        (Some(StoreProblem::Older), true, Cause::DataFromMuchOlder),
        (Some(StoreProblem::Newer), true, Cause::DataNotOpen),
        (Some(StoreProblem::Unreadable), false, Cause::DataNotOpen),
        (None, false, Cause::StartUnclear),
        (None, true, Cause::OlderProgramsRunning),
    ] {
        let refusal = Refusal {
            problems: vec!["an unrelated string".into()],
            store,
            incompatible_holder,
        };
        assert_eq!(refusal.health_cause(), expected);
    }
}
use crate::holder_launch::compat::Compat;
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
#[cfg(unix)]
use thalamus_harness::process_identity::signal_process;

/// Pause a process, and return once it stands still. The signal's sender doesn't wait for that:
/// a process on another processor can still answer a request that was sent after the signal.
#[cfg(unix)]
fn pause(process: &thalamus_harness::process_identity::ProcessIdentity) {
    assert!(matches!(signal_process(process, libc::SIGSTOP), Ok(true)));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let listed = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &process.pid.to_string()])
            .output()
            .unwrap();
        if listed.stdout.trim_ascii().starts_with(b"T") {
            return;
        }
        assert!(Instant::now() < deadline, "{process:?}: {listed:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn descriptor(store: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: crate::MODULE_ID.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: store.display().to_string(),
        },
    }
}

fn ack(store: &Path) -> subc_protocol::ModuleHelloAckBody {
    subc_protocol::ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(serde_json::to_value(descriptor(store)).unwrap()),
    }
}

/// Record a chain this build migrates one version above the version this build knows, as
/// a later build would have. Returns the chain's namespace.
fn record_ahead(store: &SqliteStore) -> &'static str {
    let (namespace, ours) = crate::cli::chain_versions()[0];
    let migrations: Vec<Migration> = (1..=ours + 1)
        .map(|version| Migration {
            version,
            statements: "SELECT 1;",
        })
        .collect();
    store.migrate(namespace, &migrations).unwrap();
    namespace
}

/// Every file under `dir` but the shared-memory index, by path, with its bytes.
fn files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if !path.to_string_lossy().ends_with("-shm") {
                let bytes = std::fs::read(&path).unwrap_or_else(|error| {
                    #[cfg(windows)]
                    if path.extension().is_some_and(|ext| ext == "lease")
                        && error.raw_os_error()
                            == Some(windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION as i32)
                    {
                        // Windows denies byte reads of the held lease. Compare its metadata
                        // here; the test checks its epoch separately after releasing it.
                        let meta = path.metadata().unwrap();
                        return format!(
                            "locked: {} bytes, modified {:?}",
                            meta.len(),
                            meta.modified().unwrap()
                        )
                        .into_bytes();
                    }
                    panic!("{}: {error}", path.display())
                });
                found.insert(path, bytes);
            }
        }
    }
    found
}

/// A store a later build migrated is refused by reading its versions beside its live
/// writer: nothing in its folder changes, and the read takes no lease, so the writer's epoch
/// is the one the next lease rises from.
#[test]
fn a_store_ahead_of_this_build_is_refused_without_its_lease_or_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let store = cortexkit_store::open_sqlite(&descriptor(&path)).unwrap();
    let namespace = record_ahead(&store);
    let epoch = store.epoch();
    let before = files(dir.path());
    let refusal = check_store(&descriptor(&path)).unwrap_err();
    assert_eq!(refusal.sentence(), crate::wire::start_hold::NEWER_STORE);
    let problems = refusal.problems;
    assert!(
        problems.len() == 1 && problems[0].contains(namespace),
        "{problems:?}"
    );
    assert_eq!(
        files(dir.path()),
        before,
        "the check changed the store's folder"
    );
    drop(store);
    let lease = cortexkit_store::acquire_store_lease(&descriptor(&path)).unwrap();
    assert_eq!(
        lease.epoch(),
        epoch + 1,
        "the check moved the lease's epoch"
    );
}

/// A cleanly closed store has no write-ahead files to read beside, so its versions can't be
/// read without the lease and the preflight passes. The start then takes the lease, reads
/// them again and refuses before any chain migrates.
#[test]
fn a_cleanly_closed_store_ahead_is_refused_once_open_before_any_chain_migrates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let store = cortexkit_store::open_sqlite(&descriptor(&path)).unwrap();
    let namespace = record_ahead(&store);
    drop(store);
    assert!(
        matches!(
            check_store(&descriptor(&path)),
            Ok(StoreVersions::Unavailable(_))
        ),
        "a cleanly closed store's versions were read without the lease"
    );
    let error = crate::wire::open_ledger(&ack(&path))
        .err()
        .expect("the start opened a store ahead of it");
    assert!(
        error.downcast_ref::<Refusal>().is_some(),
        "not refused by the version check: {error}"
    );
    // Opened again the way a start opens it, each chain's recorded version is read through
    // an empty migration run, which applies nothing.
    let store = crate::removals::open(&descriptor(&path)).unwrap();
    for (chain, _) in crate::cli::chain_versions() {
        if chain != namespace {
            assert_eq!(
                store.migrate(chain, &[]).unwrap().recorded,
                0,
                "chain {chain} migrated before the versions were checked again"
            );
        }
    }
}

/// A store this build made passes, read beside its live writer; a store not made yet
/// passes and is not created.
#[test]
fn a_store_this_build_serves_passes_and_a_missing_one_is_left_missing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    assert_eq!(check_store(&descriptor(&path)), Ok(StoreVersions::Missing));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    let opened = crate::wire::open_ledger(&ack(&path)).unwrap();
    assert!(matches!(
        check_store(&descriptor(&path)),
        Ok(StoreVersions::Read(versions)) if !versions.is_empty()
    ));
    drop(opened);
}

/// A holder whose host sleeps, launched into `data`'s holders folder, recording the plugin
/// protocols in `protocols`. Waits until it has recorded its host.
pub(crate) fn held(
    data: &Path,
    host_id: &str,
    protocols: &[&str],
) -> thalamus_holder::HolderLaunch {
    held_with(data, host_id, protocols, None)
}

/// [`held`], recording `digests` as the host's.
fn held_with(
    data: &Path,
    host_id: &str,
    protocols: &[&str],
    digests: Option<crate::holder_launch::compat::Digests>,
) -> thalamus_holder::HolderLaunch {
    let digests = digests.unwrap_or_default();
    let spec = thalamus_holder::LaunchSpec {
        launch_digest: digests.launch,
        digest_algorithm: Some(digests.algorithm).filter(|algorithm| !algorithm.is_empty()),
        host_id: host_id.into(),
        kind: "test".into(),
        plugin: thalamus_holder::record::PluginEntry {
            protocols_in_use: protocols.iter().map(|p| (*p).to_owned()).collect(),
            digest: digests.plugin,
            ..Default::default()
        },
        ..crate::tests::sleeper_spec(600)
    };
    let launched = crate::holder_launch::launch(
        data,
        &crate::holder_launch::image().unwrap(),
        &spec,
        &thalamus_holder::secret::random_hex(32),
    )
    .expect("launched");
    let path = thalamus_holder::record::record_path(&launched.dir, host_id);
    wait_until(
        Duration::from_secs(20),
        "the holder recorded its host",
        || {
            thalamus_holder::record::read_record(&path)
                .ok()
                .flatten()
                .is_some_and(|record| record.host.is_some())
        },
    );
    launched
}

fn wait_until(bound: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + bound;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[tokio::test]
async fn preflight_drains_a_relay_host_without_its_own_saved_capability() {
    use crate::holder_launch::compat::{Digests, Verdict};
    use crate::module_secrets::{holder_name, relay_name, Secrets};
    use crate::vault_relay::{capability, share::Plugin};
    let dir = tempfile::tempdir().unwrap();
    let id = crate::opencode2::held::HOST_ID;
    let digests = Digests {
        algorithm: crate::holder_launch::digest::ALGORITHM.into(),
        launch: "same-launch".into(),
        plugin: "same-plugin".into(),
    };
    let mut launched = held_with(
        dir.path(),
        id,
        &["opencode2-plugin/1"],
        Some(digests.clone()),
    );
    let holder_path = record::record_path(&launched.dir, id);
    let held = record::read_record(&holder_path).unwrap().unwrap();
    assert!(!held.relay_provisioned);

    let new_compat = || {
        let mut compat = Compat::this_build();
        compat.source = Some(crate::holder_launch::digest::source(
            dir.path(),
            Arc::new(crate::config::LaunchConfig {
                opencode2: Some(
                    serde_json::from_value(serde_json::json!({
                        "executable":"opencode", "plugin":"plugin"
                    }))
                    .unwrap(),
                ),
                ..Default::default()
            }),
        ));
        compat.digests.insert(id.into(), digests.clone().into());
        compat
    };
    let secrets = Secrets::stand_in_for(&[&launched]);
    let health = crate::health::Health::default();
    for (marked, hash, expected_to_keep) in [
        (false, None, false),
        (true, None, false),
        (
            true,
            Some(capability::hash("the wrong control secret")),
            false,
        ),
        (
            true,
            Some(capability::hash(&launched.credentials.secret)),
            true,
        ),
    ] {
        let mut held = held.clone();
        held.relay_provisioned = marked;
        record::write_record(&holder_path, &held).unwrap();
        let name = relay_name(id);
        if let Some(hash) = hash {
            secrets.delete(&name).await.unwrap();
            let saved = capability::Saved {
                bearer: capability::hash("test relay bearer"),
                holder: hash,
                plugins: vec![Plugin::Anthropic],
                proxy: None,
            };
            secrets
                .put(&name, &serde_json::to_vec(&saved).unwrap(), None)
                .await
                .unwrap();
        }
        let snapshot = secrets
            .snapshot(
                dir.path(),
                &mut crate::wire::start_hold::VaultWait::new(
                    &health,
                    &tokio::sync::watch::Sender::new(crate::wire::Serving::Starting),
                ),
            )
            .await
            .unwrap();
        assert!(snapshot.contains_key(&holder_name(id)));
        let compat = new_compat();
        note_verdict(&held, &compat, &snapshot);
        if expected_to_keep {
            assert_eq!(compat.verdict(&held), Verdict::Adopt);
        } else {
            assert!(
                matches!(compat.verdict(&held), Verdict::Drain(reason) if reason.contains("vault relay"))
            );
            // When this start's relay didn't open, a replacement would launch without a
            // capability too: the host is adopted as it is, also when it is judged again.
            compat.relay_unavailable();
            assert_eq!(compat.verdict(&held), Verdict::Adopt);
            note_verdict(&held, &compat, &snapshot);
            assert_eq!(compat.verdict(&held), Verdict::Adopt);
        }
    }
    // Only now: a start doesn't read the keys of a host that is gone.
    end(&mut launched);
}

/// Kill the holder `launched` started; its keeper then stops the host, and the record
/// becomes Gone.
fn end(launched: &mut thalamus_holder::HolderLaunch) {
    let _ = launched.child.kill();
    let _ = launched.child.wait();
    let path = thalamus_holder::record::record_path(&launched.dir, &launched.record.host_id);
    wait_until(Duration::from_secs(20), "the record is Gone", || {
        thalamus_holder::record::read_record(&path)
            .ok()
            .flatten()
            .is_some_and(|record| record::absence(&record) == Absence::Gone)
    });
}

fn record_bytes(launched: &thalamus_holder::HolderLaunch) -> Vec<u8> {
    std::fs::read(thalamus_holder::record::record_path(
        &launched.dir,
        &launched.record.host_id,
    ))
    .unwrap()
}

/// A holder speaking a plugin protocol this build doesn't serve refuses the start whether
/// it answers `describe` or is paused and judged from its record, and the check changes
/// nothing about it. A build that also serves that protocol, beside its own, adopts it;
/// once the record is Gone it never refuses, whatever it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_this_build_cant_serve_refuses_live_or_paused_and_a_gone_one_never() {
    let data = tempfile::tempdir().unwrap();
    let mut launched = held(data.path(), "skewed", &["pi-head/99"]);
    let dir = launched.dir.clone();
    let before = record_bytes(&launched);
    let this_build = Compat::this_build();
    let secrets = crate::module_secrets::snapshot_for(&[&launched]);
    let live = check_holders(&dir, &this_build, &secrets, Duration::from_secs(5)).await;
    assert!(
        live.len() == 1 && live[0].contains("pi-head/99"),
        "the live holder: {live:?}"
    );
    #[cfg(unix)]
    {
        let holder = launched.record.holder.identity.clone();
        pause(&holder);
        let started = Instant::now();
        let paused = check_holders(&dir, &this_build, &secrets, Duration::from_millis(800)).await;
        assert!(matches!(signal_process(&holder, libc::SIGCONT), Ok(true)));
        assert!(
            paused.len() == 1 && paused[0].contains("pi-head/99"),
            "the paused holder: {paused:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
    }
    let mut older = Compat::this_build();
    older.plugin_protocols.insert("pi-head/99".into());
    assert_eq!(
        check_holders(&dir, &older, &secrets, Duration::from_secs(5)).await,
        Vec::<String>::new(),
        "a build serving the protocol in use beside its own refused"
    );
    assert_eq!(
        record_bytes(&launched),
        before,
        "the check changed the record"
    );
    end(&mut launched);
    assert_eq!(
        check_holders(&dir, &this_build, &secrets, Duration::from_secs(5)).await,
        Vec::<String>::new(),
        "a Gone record refused the start"
    );
}

/// With two holders paused, the preflight waits one bound in all, not one per holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(unix)]
async fn the_preflight_waits_on_every_holder_at_once() {
    let data = tempfile::tempdir().unwrap();
    let mut first = held(data.path(), "first", &[]);
    let mut second = held(data.path(), "second", &[]);
    let paused = [
        first.record.holder.identity.clone(),
        second.record.holder.identity.clone(),
    ];
    for holder in &paused {
        pause(holder);
    }
    let started = Instant::now();
    let problems = check_holders(
        &first.dir,
        &Compat::this_build(),
        &crate::module_secrets::snapshot_for(&[&first, &second]),
        Duration::from_secs(2),
    )
    .await;
    let took = started.elapsed();
    for holder in &paused {
        assert!(matches!(signal_process(holder, libc::SIGCONT), Ok(true)));
    }
    assert_eq!(problems, Vec::<String>::new());
    assert!(
        took < Duration::from_millis(3500),
        "the preflight waited on the paused holders one after another: {took:?}"
    );
    end(&mut first);
    end(&mut second);
}

/// A holder the preflight found silent isn't waited on again by the start's adoption: its
/// first attach answers at once, so the start names it Unknown within one hello bound, not
/// two. The next attach, the re-ask, sends a real `hello` again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(unix)]
async fn a_holder_silent_at_the_preflight_isnt_waited_on_again_at_adoption() {
    let data = tempfile::tempdir().unwrap();
    let mut first = held(data.path(), "first", &[]);
    let holder = first.record.holder.identity.clone();
    pause(&holder);
    let compat = Compat::this_build();
    let wait = Duration::from_secs(2);
    let secrets = crate::module_secrets::Secrets::stand_in_for(&[&first]);
    assert_eq!(
        check_holders(
            &first.dir,
            &compat,
            &crate::module_secrets::snapshot_for(&[&first]),
            wait
        )
        .await,
        Vec::<String>::new()
    );
    let attach = || {
        thalamus_holder::attached::Attached::attach(
            &secrets,
            &first.record,
            1,
            wait,
            tokio::sync::mpsc::unbounded_channel().0,
            None,
            &compat,
        )
    };
    let started = Instant::now();
    let adopted = attach().await.err();
    let took = started.elapsed();
    assert!(adopted.is_some(), "a paused holder was attached");
    assert!(
        took < Duration::from_millis(500),
        "the adoption waited on a holder the preflight found silent: {took:?}"
    );
    let started = Instant::now();
    assert!(attach().await.is_err(), "a paused holder was attached");
    let took = started.elapsed();
    assert!(matches!(signal_process(&holder, libc::SIGCONT), Ok(true)));
    assert!(took >= wait, "the re-ask didn't send a hello: {took:?}");
    end(&mut first);
}

/// The start's preflight phase: refused, the instance serves nothing and names the refusal
/// on health, and leaves the store as it was, its lease included; once the record it can't
/// serve is Gone, the next re-ask passes and the store opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_start_opens_no_store_until_a_later_preflight_passes() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("store.db");
    // The store an earlier start left, closed.
    drop(crate::wire::open_ledger(&ack(&path)).unwrap());
    let mut launched = held(data.path(), "skewed", &["pi-head/99"]);
    let store_files = || {
        let mut found = files(data.path());
        // The check itself leaves the checksums of the hosts' files for the next one.
        let checksums = data.path().join("launch-files.json");
        found.retain(|path, _| {
            !path.starts_with(thalamus_holder::holders_dir(data.path())) && *path != checksums
        });
        found
    };
    let before = store_files();
    let health = Arc::new(crate::health::Health::default());
    let drain = Arc::new(crate::drain::Drain::default());
    let (serving, mut watched) = tokio::sync::watch::channel(crate::wire::Serving::Starting);
    let started = {
        let (health, drain, ack) = (health.clone(), drain.clone(), ack(&path));
        let secrets = crate::module_secrets::snapshot_for(&[&launched]);
        tokio::spawn(async move {
            crate::wire::open_compatible_within(
                &crate::wire::ModuleStorage::from_ack(&ack).unwrap(),
                &health,
                &drain,
                &serving,
                Duration::from_secs(2),
                Duration::from_millis(300),
                &Default::default(),
                &secrets,
                Default::default(),
            )
            .await
            .is_some()
        })
    };
    tokio::time::timeout(
        Duration::from_secs(60),
        watched.wait_for(|now| matches!(now, crate::wire::Serving::Refused(_))),
    )
    .await
    .expect("the start was never refused")
    .unwrap();
    let (status, reason, _) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    assert!(
        reason.as_deref().is_some_and(|r| r.contains("pi-head/99")),
        "health doesn't name the refusal: {reason:?}"
    );
    assert_eq!(
        health.health_report().summary.as_deref(),
        Some(crate::wire::start_hold::RUNNING_HOSTS)
    );
    assert_eq!(
        health.report_with_cause().1,
        Some(crate::causes::HarnessCause::OlderProgramsRunning)
    );
    // A few re-asks, none of which opens the store, takes its lease or attaches the holder.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        store_files(),
        before,
        "a refused start changed the store or its lease"
    );
    assert_eq!(
        thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
            &launched.dir,
            "skewed"
        ))
        .unwrap()
        .unwrap()
        .highest_generation,
        0
    );
    let ended = tokio::task::spawn_blocking(move || end(&mut launched));
    ended.await.unwrap();
    let opened = tokio::time::timeout(Duration::from_secs(60), started)
        .await
        .expect("the re-ask never passed once the record was Gone")
        .unwrap();
    assert!(opened, "the start ended without a store");
    assert_ne!(
        store_files(),
        before,
        "the store didn't open once the preflight passed"
    );
    assert_eq!(health.report().2["components"]["preflight"]["ready"], true);
}

/// A store that doesn't open holds the start, for whatever cause, and is opened by the next
/// attempt after the cause has gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_that_did_not_open_is_opened_once_its_cause_is_gone() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("store.db");
    let writer = cortexkit_store::acquire_store_lease(&descriptor(&path)).unwrap();
    // The second cause: something that isn't a database sits where the store belongs.
    std::fs::create_dir(&path).unwrap();
    let health = Arc::new(crate::health::Health::default());
    let drain = Arc::new(crate::drain::Drain::default());
    let (serving, mut watched) = tokio::sync::watch::channel(crate::wire::Serving::Starting);
    let started = {
        let (health, ack) = (health.clone(), ack(&path));
        tokio::spawn(async move {
            crate::wire::open_compatible_within(
                &crate::wire::ModuleStorage::from_ack(&ack).unwrap(),
                &health,
                &drain,
                &serving,
                Duration::from_secs(2),
                Duration::from_millis(300),
                &Default::default(),
                &Default::default(),
                Default::default(),
            )
            .await
            .is_some()
        })
    };
    let mut refused_with = async |words: &str| {
        let refused = tokio::time::timeout(
            Duration::from_secs(60),
            watched.wait_for(
                |now| matches!(now, crate::wire::Serving::Refused(why) if why.contains(words)),
            ),
        );
        drop(
            refused
                .await
                .expect("messages aren't told the cause")
                .unwrap(),
        );
        let (report, cause) = health.report_with_cause();
        assert_eq!(cause, Some(crate::causes::HarnessCause::DataNotOpen));
        assert_eq!(
            report.status,
            subc_protocol::session::HealthStatus::Degraded
        );
        let summary = report.summary.unwrap();
        assert!(summary.contains(words), "{summary}");
        assert_eq!(
            report.metrics.unwrap()["components"]["store"]["ready"],
            false
        );
    };
    refused_with("Another copy of Third-Party Harnesses is still using its data").await;
    drop(writer);
    refused_with("Third-Party Harnesses can't start: ").await;
    std::fs::remove_dir(&path).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(60), started)
        .await
        .expect("the store wasn't tried again")
        .unwrap());
    assert!(matches!(&*watched.borrow(), crate::wire::Serving::Starting));
    assert_eq!(health.report().2["components"]["preflight"]["ready"], true);
}

/// A drain notice while the start is refused ends the start without opening the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_while_refused_ends_the_start_without_opening_the_store() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("store.db");
    let mut launched = held(data.path(), "skewed", &["pi-head/99"]);
    let health = Arc::new(crate::health::Health::default());
    let drain = Arc::new(crate::drain::Drain::default());
    let (serving, mut watched) = tokio::sync::watch::channel(crate::wire::Serving::Starting);
    let started = {
        let (health, drain, ack) = (health.clone(), drain.clone(), ack(&path));
        let secrets = crate::module_secrets::snapshot_for(&[&launched]);
        tokio::spawn(async move {
            crate::wire::open_compatible_within(
                &crate::wire::ModuleStorage::from_ack(&ack).unwrap(),
                &health,
                &drain,
                &serving,
                Duration::from_secs(2),
                Duration::from_secs(60),
                &Default::default(),
                &secrets,
                Default::default(),
            )
            .await
            .is_none()
        })
    };
    tokio::time::timeout(
        Duration::from_secs(60),
        watched.wait_for(|now| matches!(now, crate::wire::Serving::Refused(_))),
    )
    .await
    .expect("the start was never refused")
    .unwrap();
    drain.on_draining(crate::drain::Notice {
        reason: subc_client_rs::RouteCloseReason::Disable,
        deadline: std::time::SystemTime::now() + Duration::from_secs(5),
        accepting: false,
    });
    let ended = tokio::time::timeout(Duration::from_secs(60), started)
        .await
        .expect("the drain didn't end the refused start")
        .unwrap();
    assert!(ended, "the start went on past the drain");
    assert!(!path.exists(), "the drained start opened the store");
    tokio::task::spawn_blocking(move || end(&mut launched))
        .await
        .unwrap();
}

/// Two instances started at once on one data folder both pass the read-only preflight and
/// race at the store lease. The one that loses holds no store, so it has no generation and
/// attaches to no holder; the winner raised the lease once and adopts the host.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_instances_started_at_once_the_one_losing_the_lease_changes_nothing() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("store.db");
    // The store exists, closed, from an earlier start.
    drop(crate::wire::open_ledger(&ack(&path)).unwrap());
    let earlier = cortexkit_store::acquire_store_lease(&descriptor(&path))
        .unwrap()
        .epoch();
    let mut launched = held(data.path(), "shared", &[]);
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let start = |barrier: Arc<tokio::sync::Barrier>| {
        let (data, path) = (data.path().to_path_buf(), path.clone());
        let secrets = crate::module_secrets::snapshot_for(&[&launched]);
        tokio::spawn(async move {
            check(
                &data,
                &descriptor(&path),
                &Compat::this_build(),
                &secrets,
                Duration::from_secs(5),
            )
            .await
            .expect("the preflight refused");
            barrier.wait().await;
            tokio::task::spawn_blocking(move || crate::wire::open_ledger(&ack(&path)))
                .await
                .unwrap()
        })
    };
    let (one, two) = (start(barrier.clone()), start(barrier));
    let (one, two) = (one.await.unwrap(), two.await.unwrap());
    let (winner, loser) = match (one, two) {
        (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
        (Ok(_), Ok(_)) => panic!("both instances took the store lease"),
        (Err(one), Err(two)) => panic!("neither instance opened the store: {one}; {two}"),
    };
    assert!(
        loser.to_string().contains("lease"),
        "the loser didn't report the held lease: {loser}"
    );
    let (store, _, _) = &winner;
    assert_eq!(store.epoch(), earlier + 1, "the lease rose more than once");
    let classified = thalamus_holder::classify::classify(
        &crate::module_secrets::Secrets::stand_in_for(&[&launched]),
        &thalamus_holder::record::record_path(&launched.dir, "shared"),
        store.epoch(),
        Duration::from_secs(5),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &Compat::this_build(),
    )
    .await;
    assert!(
        matches!(
            classified,
            thalamus_holder::classify::Classification::Live(_)
        ),
        "{classified:?}"
    );
    drop(classified);
    let record = thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &launched.dir,
        "shared",
    ))
    .unwrap()
    .unwrap();
    assert_eq!(record.highest_generation, store.epoch());
    drop(winner);
    tokio::task::spawn_blocking(move || end(&mut launched))
        .await
        .unwrap();
}

/// A held host's digests never refuse the start. Of two held hosts whose plugin digests are
/// this build's, one launched with other settings, both are adopted, that one flagged, and
/// a restart into this build keeps them; neither check stops a host. A host whose plugin
/// digest differs is to be replaced: it isn't adopted, and a restart into this build stops
/// the hosts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_digests_never_refuse_the_start_and_only_a_plugin_difference_ends_a_restart() {
    let data = tempfile::tempdir().unwrap();
    for (path, content) in [("bin/opencode", "opencode"), ("plugin/index.ts", "bridge")] {
        let path = data.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    std::fs::write(
        data.path().join("config.json"),
        serde_json::json!({"format":2,"opencode2": {
            "executable": data.path().join("bin/opencode"),
            "plugin": data.path().join("plugin"),
        }})
        .to_string(),
    )
    .unwrap();
    let expected =
        crate::holder_launch::digest::expected(data.path(), crate::config::tests::at(data.path()))
            .remove("opencode2")
            .expect("the server's digests");
    let other_launch = crate::holder_launch::compat::Digests {
        launch: "sha256:launched-with-other-settings".into(),
        ..expected.clone()
    };
    let mut flagged = held_with(data.path(), "opencode2", &[], Some(other_launch));
    let mut same = held_with(data.path(), "second", &[], Some(expected.clone()));
    let dir = flagged.dir.clone();
    let mut compat = crate::wire::start_compat(data.path(), crate::config::tests::at(data.path()));
    // Startup drains any held host whose saved vault-relay grant it can't restore.
    // These sleeper hosts were launched without a vault, so that check would drain
    // them and hide the digest verdicts this test is about; switch it off here.
    compat.source = None;
    // Keep exercising the flagged policy with an explicit expectation; the real
    // startup now drains OpenCode when its launch changes.
    compat
        .digests
        .get_mut("opencode2")
        .unwrap()
        .replace_changed_launch = false;
    // A second configured host, expected exactly as it was launched.
    compat
        .digests
        .insert("second".into(), expected.clone().into());
    assert_eq!(
        check_holders(
            &dir,
            &compat,
            &crate::module_secrets::snapshot_for(&[&flagged, &same]),
            Duration::from_secs(5)
        )
        .await,
        Vec::<String>::new(),
        "a launch digest refused the start"
    );
    assert_eq!(
        compat.judged.flagged().into_keys().collect::<Vec<_>>(),
        ["opencode2"]
    );
    for host in ["opencode2", "second"] {
        let classified = thalamus_holder::classify::classify(
            &crate::module_secrets::Secrets::stand_in_for(&[&flagged, &same]),
            &thalamus_holder::record::record_path(&dir, host),
            1,
            Duration::from_secs(5),
            tokio::sync::mpsc::unbounded_channel().0,
            None,
            &compat,
        )
        .await;
        assert!(
            matches!(
                classified,
                thalamus_holder::classify::Classification::Live(_)
            ),
            "{host}: {classified:?}"
        );
    }
    assert_eq!(
        crate::holder_launch::digest::not_adoptable(data.path()),
        Vec::<String>::new(),
        "a launch digest ended a restart"
    );
    for host in ["opencode2", "second"] {
        let record =
            thalamus_holder::record::read_record(&thalamus_holder::record::record_path(&dir, host))
                .unwrap()
                .unwrap();
        assert!(!record.stopped, "the check stopped {host}");
        assert!(matches!(record::absence(&record), Absence::NotProven(_)));
    }
    tokio::task::spawn_blocking(move || {
        end(&mut flagged);
        end(&mut same);
    })
    .await
    .unwrap();

    let other_plugin = crate::holder_launch::compat::Digests {
        plugin: "sha256:another-plugin".into(),
        ..expected
    };
    let mut replaced = held_with(data.path(), "opencode2", &[], Some(other_plugin));
    let compat = crate::wire::start_compat(data.path(), crate::config::tests::at(data.path()));
    assert_eq!(
        check_holders(
            &dir,
            &compat,
            &crate::module_secrets::snapshot_for(&[&replaced]),
            Duration::from_secs(5)
        )
        .await,
        Vec::<String>::new(),
        "a plugin digest refused the start"
    );
    let classified = thalamus_holder::classify::classify(
        &crate::module_secrets::Secrets::stand_in_for(&[&replaced]),
        &thalamus_holder::record::record_path(&dir, "opencode2"),
        2,
        Duration::from_secs(5),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &compat,
    )
    .await;
    assert!(
        matches!(&classified, thalamus_holder::classify::Classification::Unknown(why) if why.contains("to be replaced")),
        "{classified:?}"
    );
    drop(classified);
    assert_eq!(
        crate::holder_launch::digest::not_adoptable(data.path()),
        Vec::<String>::new(),
        "a plugin difference ended a restart rather than leave the host for the next start to replace"
    );
    tokio::task::spawn_blocking(move || end(&mut replaced))
        .await
        .unwrap();
}
