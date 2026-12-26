use super::*;
use crate::harness_versions::{ListEndpoint, Trust};
use tokio::sync::oneshot;

const BROKEN: &str = "fixture withdrew version 2";

fn platform() -> &'static str {
    ArtifactPlatform::native().unwrap().as_str()
}

fn listed(version: &str, artifact: &ArtifactId, url: &str) -> Value {
    json!({
        "version":version, "label":"verified",
        "artifacts":{(platform()):{"kind":artifact.kind, "entry":artifact.entry, "sha256":artifact.sha256, "url":url}}
    })
}

fn document(seq: u64, default: &str, versions: Vec<Value>) -> Vec<u8> {
    signed_list(
        seq,
        json!({"claude-code":{"default":default, "versions":versions}}),
    )
}

type Context = Arc<Mutex<(Arc<Trust>, Timestamp)>>;

fn client(rig: &Rig, envelope: &[u8]) -> (ListClient, Context) {
    let active = Arc::new(fixture_trust("active"));
    let now = ISSUED.parse().unwrap();
    let state = ListState::open(rig.temp.path(), Some(&active), now, Some(envelope));
    let context = Arc::new(Mutex::new((active, now)));
    let read = context.clone();
    let client = ListClient::new(state, move || {
        let (trust, now) = &*read.lock().unwrap();
        (Some(trust.clone()), *now)
    });
    assert_eq!(client.read(|state, _, _| state.held_seq()), Some(1));
    (client, context)
}

fn eligible(list: &ListClient) -> InstallTarget {
    list.read(|state, trust, now| {
        InstallTarget::from(
            &state
                .eligible_default(CC.into(), platform(), trust, now)
                .unwrap(),
        )
    })
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    time::timeout(Duration::from_secs(8), future)
        .await
        .expect("test barrier or job did not finish")
}

async fn finished(store: &InstallStore) -> Option<JobState> {
    bounded(async {
        loop {
            let state = store.job_state(CC).unwrap();
            if !matches!(state, Some(JobState::Running(_))) {
                return state;
            }
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

fn assert_failed(state: Option<JobState>, reason_part: &str, bytes: Option<usize>) {
    let Some(JobState::Failed {
        reason, progress, ..
    }) = state
    else {
        panic!("expected a failed job, got {state:?}");
    };
    assert!(
        reason.contains(reason_part),
        "expected {reason_part:?}, got {reason:?}"
    );
    assert_eq!(progress.received_bytes, bytes.unwrap_or_default() as u64);
    assert_eq!(progress.total_bytes, bytes.map(|size| size as u64));
}

fn ready_path(store: &InstallStore, version: &str) -> PathBuf {
    let copy = store.selected(CC, SelectionMode::Status).unwrap().unwrap();
    assert_eq!(copy.version, version);
    store.layout(CC).child(version).join(copy.entry)
}

fn pause(expected: Boundary) -> (Hook, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (arrive, arrived) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let hook: Hook = Box::new(move |boundary| {
        Box::pin(async move {
            assert_eq!(boundary, expected);
            arrive.send(()).unwrap();
            released.await.unwrap();
        })
    });
    (hook, arrived, release)
}

fn place(rig: &Rig, target: &InstallTarget, executable: &[u8]) -> InstallJob {
    let mut job = rig.begin(CC, target.clone()).unwrap();
    let entry = job.create_stage().unwrap().join(ENTRY);
    fs::create_dir(entry.parent().unwrap()).unwrap();
    fs::write(&entry, executable).unwrap();
    fs::set_permissions(entry, fs::Permissions::from_mode(0o700)).unwrap();
    job.record_placement(|| Ok(target.clone())).unwrap();
    job.publish_placement().unwrap();
    job
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    Download,
    Placed,
    Reselect,
}

#[derive(Clone, Copy, Debug)]
enum Change {
    Expired,
    Closed,
    Broken,
    Digest,
    Damaged,
}

impl Change {
    fn reason(self) -> &'static str {
        match self {
            Self::Expired => "ran out on 2 January 2040",
            Self::Closed => "closed",
            Self::Broken => BROKEN,
            Self::Digest => "artifact identity changed",
            Self::Damaged => "high-water is damaged",
        }
    }
}

async fn respond(mut socket: TcpStream, body: &[u8]) {
    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}

async fn check_change(at: At, change: Change) {
    let rig = Rig::new();
    rig.old_selection();
    let fixture = tempfile::tempdir().unwrap();
    let executable = native_fixture(fixture.path(), "2 (Claude Code)");
    let artifact = tar_file(ENTRY, &executable);
    let server = listener().await;
    let url = format!("http://{}/artifact", server.local_addr().unwrap());
    let for_two = target("2", url.clone(), "tgz", ENTRY, &artifact);
    let old_path = ready_path(&rig.store, "1");
    let old_bytes = fs::read(&old_path).unwrap();
    let entry = listed("2", &for_two.artifact, &url);
    let (mut list, context) = client(&rig, &document(1, "2", vec![entry.clone()]));

    let mut refresh = None;
    if matches!(change, Change::Broken | Change::Digest) {
        let newer = if matches!(change, Change::Broken) {
            let other = listed("3", &for_two.artifact, &url);
            document(
                2,
                "3",
                vec![
                    other,
                    json!({"version":"2", "label":"known_broken", "reason":BROKEN}),
                ],
            )
        } else {
            let mut altered = entry;
            altered["artifacts"][platform()]["sha256"] = json!(sha256(b"a different artifact"));
            document(2, "2", vec![altered])
        };
        let versions = listener().await;
        let endpoint = ListEndpoint::parse(&format!(
            "http://{}/versions",
            versions.local_addr().unwrap()
        ))
        .unwrap();
        let (send, wait) = oneshot::channel();
        let worker = tokio::spawn(async move {
            let (socket, seen) = request(versions).await;
            assert!(seen.starts_with("GET /versions "));
            wait.await.unwrap();
            respond(socket, &newer).await;
        });
        refresh = Some((send, worker));
        list.start(endpoint).unwrap();
    }
    let list = Arc::new(list);

    let before = if at == At::Reselect {
        place(&rig, &for_two, &executable).simulate_stop();
        Some(rig.store.layout(CC).read().unwrap().versions["2"].directory)
    } else {
        None
    };
    let mut pending_download = None;
    let mut release_commit = None;
    let mut transfer = None;
    let mut unused_server = None;
    let start = eligible(&list);
    match at {
        At::Download => {
            let unexpected: Hook =
                Box::new(|_| Box::pin(async { panic!("a revoked download was published") }));
            start_or_join(&rig.store, CC, start, list.clone(), Some(unexpected)).unwrap();
            let (socket, seen) = bounded(request(server)).await;
            assert!(seen.starts_with("GET /artifact "));
            pending_download = Some(socket);
            assert_eq!(
                rig.store.job_state(CC).unwrap(),
                Some(JobState::Running(DownloadProgress::default()))
            );
            assert_eq!(rig.store.remove(CC).unwrap_err().code(), "busy");
        }
        At::Placed | At::Reselect => {
            let boundary = if at == At::Placed {
                Boundary::Published
            } else {
                Boundary::Reselection
            };
            let (hook, arrived, release) = pause(boundary);
            if at == At::Placed {
                let body = artifact.clone();
                transfer = Some(tokio::spawn(async move {
                    let (socket, _) = request(server).await;
                    respond(socket, &body).await;
                }));
            } else {
                unused_server = Some(server);
            }
            start_or_join(&rig.store, CC, start, list.clone(), Some(hook)).unwrap();
            bounded(arrived).await.unwrap();
            let state = rig.store.layout(CC).read().unwrap();
            assert_eq!(state.versions["2"].phase, Phase::Placed);
            assert_eq!(state.selected.as_deref(), Some("1"));
            release_commit = Some(release);
        }
    }
    assert_eq!(ready_path(&rig.store, "1"), old_path);

    match change {
        Change::Expired => context.lock().unwrap().1 = TOO_OLD.parse().unwrap(),
        Change::Closed => context.lock().unwrap().0 = Arc::new(fixture_trust("retired")),
        Change::Damaged => fs::write(
            rig.temp.path().join("harness-versions.high-water.json"),
            b"not JSON",
        )
        .unwrap(),
        Change::Broken | Change::Digest => {
            let (release, worker) = refresh.unwrap();
            release.send(()).unwrap();
            bounded(worker).await.unwrap();
            bounded(async {
                while list.read(|state, _, _| state.held_seq()) != Some(2) {
                    time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
        }
    }
    if let Some(socket) = pending_download {
        respond(socket, &artifact).await;
    }
    if let Some(release) = release_commit {
        release.send(()).unwrap();
    }
    assert_failed(
        finished(&rig.store).await,
        change.reason(),
        (at != At::Reselect).then_some(artifact.len()),
    );
    if let Some(worker) = transfer {
        bounded(worker).await.unwrap();
    }
    if let Some(server) = unused_server {
        assert!(time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err());
    }
    let layout = rig.store.layout(CC);
    let state = layout.read().unwrap();
    assert_eq!(state.selected.as_deref(), Some("1"));
    assert_eq!(fs::read(ready_path(&rig.store, "1")).unwrap(), old_bytes);
    assert!(Command::new(old_path).output().unwrap().status.success());
    assert!(layout
        .names()
        .unwrap()
        .iter()
        .all(|n| !n.to_string_lossy().starts_with(".install-") || n == ".install-state.json"));
    assert_eq!(
        state.versions.get("2").map(|record| record.directory),
        before
    );
    if before.is_some() {
        assert_eq!(fs::read(layout.child("2").join(ENTRY)).unwrap(), executable);
    } else {
        assert!(!layout.child("2").exists());
    }
    Arc::try_unwrap(list)
        .ok()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}

macro_rules! change_case {
    ($name:ident, $at:ident, $change:ident) => {
        #[tokio::test]
        async fn $name() {
            check_change(At::$at, Change::$change).await;
        }
    };
}

change_case!(install_job_download_refuses_expiry, Download, Expired);
change_case!(install_job_download_refuses_key_closure, Download, Closed);
change_case!(
    install_job_download_refuses_broken_version,
    Download,
    Broken
);
change_case!(
    install_job_download_refuses_changed_digest,
    Download,
    Digest
);
change_case!(install_job_placement_refuses_expiry, Placed, Expired);
change_case!(install_job_placement_refuses_key_closure, Placed, Closed);
change_case!(install_job_placement_refuses_broken_version, Placed, Broken);
change_case!(install_job_placement_refuses_changed_digest, Placed, Digest);
change_case!(
    install_job_placement_refuses_damaged_high_water,
    Placed,
    Damaged
);
change_case!(install_job_reselection_refuses_expiry, Reselect, Expired);
change_case!(
    install_job_reselection_refuses_key_closure,
    Reselect,
    Closed
);
change_case!(
    install_job_reselection_refuses_broken_version,
    Reselect,
    Broken
);
change_case!(
    install_job_reselection_refuses_changed_digest,
    Reselect,
    Digest
);

#[tokio::test]
async fn install_job_simultaneous_starts_join_and_retry_after_failed_transfer() {
    let rig = Rig::new();
    rig.old_selection();
    let fixture = tempfile::tempdir().unwrap();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
    let server = Arc::new(listener().await);
    let url = format!("http://{}/artifact", server.local_addr().unwrap());
    let target = target("2", url.clone(), "tgz", ENTRY, &bytes);
    let (list, _) = client(
        &rig,
        &document(1, "2", vec![listed("2", &target.artifact, &url)]),
    );
    let list = Arc::new(list);

    let gate = Arc::new(std::sync::Barrier::new(2));
    let callers = [0, 1].map(|_| {
        let (gate, list, store) = (gate.clone(), list.clone(), rig.store.clone());
        let target = eligible(&list);
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let _context = runtime.enter();
            gate.wait();
            store.start_or_join(CC, target, list).unwrap()
        })
    });
    for caller in callers {
        assert_eq!(caller.join().unwrap(), DownloadProgress::default());
    }
    let (mut socket, _) = bounded(server.accept()).await.unwrap();
    assert!(bounded(request_head(&mut socket))
        .await
        .starts_with("GET /artifact "));
    assert_eq!(
        rig.store.job_state(CC).unwrap(),
        Some(JobState::Running(DownloadProgress::default()))
    );
    assert_eq!(rig.store.check_remove_busy(CC).unwrap_err().code(), "busy");
    ready_path(&rig.store, "1");
    assert!(
        time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err(),
        "duplicate job connected"
    );
    let mut wrong = bytes.clone();
    wrong[0] ^= 1;
    respond(socket, &wrong).await;
    assert_failed(finished(&rig.store).await, "SHA-256", Some(bytes.len()));
    rig.assert_unchanged();

    assert_eq!(
        rig.store.start_or_join(CC, eligible(&list), list).unwrap(),
        DownloadProgress::default()
    );
    let (mut socket, _) = bounded(server.accept()).await.unwrap();
    assert!(bounded(request_head(&mut socket))
        .await
        .starts_with("GET /artifact "));
    respond(socket, &bytes).await;
    assert_eq!(finished(&rig.store).await, None);
    let state = rig.store.layout(CC).read().unwrap();
    assert_eq!(state.rollback.as_deref(), Some("1"));
    assert_eq!(state.versions["2"].phase, Phase::Committed);
    ready_path(&rig.store, "2");
}

#[tokio::test]
async fn install_job_probes_the_old_selection_before_publishing_the_new_one() {
    let rig = Rig::new();
    let seen = rig.temp.path().join("seen-by-probe");
    let harness = rig.store.layout(CC).child("");
    let script = format!(
        "#!/bin/sh\necho '{}'* > '{}'\necho '1 (Claude Code)'\n",
        harness.display(),
        seen.display()
    );
    rig.select_old(script.as_bytes());
    let fixture = tempfile::tempdir().unwrap();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
    let (url, transfer) = serve(bytes.clone()).await;
    let target = target("2", url.clone(), "tgz", ENTRY, &bytes);
    let (list, _) = client(
        &rig,
        &document(1, "2", vec![listed("2", &target.artifact, &url)]),
    );
    let list = Arc::new(list);
    rig.store.start_or_join(CC, eligible(&list), list).unwrap();
    bounded(transfer).await.unwrap();
    assert_eq!(finished(&rig.store).await, None);
    ready_path(&rig.store, "2");
    assert_eq!(
        rig.store.layout(CC).read().unwrap().rollback.as_deref(),
        Some("1")
    );
    // A probe that ran after the rename would list version 2 here, and a stop during it
    // would leave the probe's own work directory with nothing that records it.
    assert_eq!(
        fs::read_to_string(seen).unwrap().trim_end(),
        harness.join("1").to_str().unwrap()
    );
}

#[tokio::test]
async fn install_job_panic_cleans_placement_and_frees_the_slot() {
    let rig = Rig::new();
    rig.old_selection();
    let fixture = tempfile::tempdir().unwrap();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
    let (url, transfer) = serve(bytes.clone()).await;
    let target = target("2", url.clone(), "tgz", ENTRY, &bytes);
    let (list, _) = client(
        &rig,
        &document(1, "2", vec![listed("2", &target.artifact, &url)]),
    );
    let list = Arc::new(list);

    let panic_after_publish: Hook = Box::new(|boundary| {
        Box::pin(async move {
            assert_eq!(boundary, Boundary::Published);
            panic!("injected panic after publication");
        })
    });
    start_or_join(
        &rig.store,
        CC,
        eligible(&list),
        list,
        Some(panic_after_publish),
    )
    .unwrap();
    bounded(transfer).await.unwrap();
    assert_failed(
        finished(&rig.store).await,
        "stopped before completion",
        Some(bytes.len()),
    );
    rig.assert_unchanged();
    assert!(rig.store.check_remove_busy(CC).is_ok());
    assert!(rig.store.job_state(CC).unwrap().is_some());
    rig.store.clear_failure(CC).unwrap();
    assert_eq!(rig.store.job_state(CC).unwrap(), None);
}

#[tokio::test]
async fn install_job_restart_retries_unpublished_and_reselects_published() {
    for published in [false, true] {
        let rig = Rig::new();
        rig.old_selection();
        let fixture = tempfile::tempdir().unwrap();
        let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
        let (url, transfer) = serve(bytes.clone()).await;
        let retry_endpoint = listener().await;
        let retry_url = format!("http://{}/retry", retry_endpoint.local_addr().unwrap());
        let target = target("2", url, "tgz", ENTRY, &bytes);
        let (list, _) = client(
            &rig,
            &document(1, "2", vec![listed("2", &target.artifact, &retry_url)]),
        );
        let list = Arc::new(list);
        let mut job = rig
            .begin(CC, target)
            .unwrap()
            .download_and_stage(|_| ())
            .await
            .unwrap();
        bounded(transfer).await.unwrap();
        job.record_checked(Authorization::List(&list)).unwrap();
        if published {
            job.publish_placement().unwrap();
        }
        let pending_identity = job.pending.unwrap();
        job.simulate_stop();

        let restarted = InstallStore::new(rig.temp.path().canonicalize().unwrap());
        restarted.recover(CC).unwrap();
        ready_path(&restarted, "1");
        let layout = restarted.layout(CC);
        assert_eq!(layout.child("2").exists(), published);
        assert_eq!(layout.read().unwrap().versions.contains_key("2"), published);
        assert!(layout
            .names()
            .unwrap()
            .iter()
            .all(|n| !n.to_string_lossy().starts_with(".install-") || n == ".install-state.json"));
        restarted.start_or_join(CC, eligible(&list), list).unwrap();
        if published {
            assert_eq!(finished(&restarted).await, None);
            assert!(
                time::timeout(Duration::from_millis(50), retry_endpoint.accept())
                    .await
                    .is_err()
            );
            assert_eq!(
                layout.read().unwrap().versions["2"].directory,
                pending_identity
            );
        } else {
            let (socket, request) = bounded(request(retry_endpoint)).await;
            assert!(request.starts_with("GET /retry "));
            respond(socket, &bytes).await;
            assert_eq!(finished(&restarted).await, None);
        }
        let state = layout.read().unwrap();
        assert_eq!(state.selected.as_deref(), Some("2"));
        assert_eq!(state.rollback.as_deref(), Some("1"));
        restarted.remove(CC).unwrap();
        assert!(!layout.child("2").exists());
    }
}

/// The person or a virus scanner deleted the installed folder. Its record is worth nothing
/// then, and the version is downloaded again.
#[tokio::test]
async fn install_job_downloads_a_deleted_version_again() {
    for selected in [true, false] {
        let rig = Rig::new();
        rig.old_selection();
        let fixture = tempfile::tempdir().unwrap();
        let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
        let (url, transfer) = serve(bytes.clone()).await;
        let two = target("2", url, "tgz", ENTRY, &bytes);
        let mut job = rig
            .begin(CC, two.clone())
            .unwrap()
            .download_and_stage(|_| ())
            .await
            .unwrap();
        bounded(transfer).await.unwrap();
        job.record_placement(|| Ok(two.clone())).unwrap();
        job.publish_placement().unwrap();
        if selected {
            job.commit("2", OutgoingSelection::Usable("1"), || Ok(two.clone()))
                .unwrap();
        }
        job.simulate_stop();
        fs::remove_dir_all(rig.store.layout(CC).child("2")).unwrap();

        let (url, transfer) = serve(bytes.clone()).await;
        let (list, _) = client(
            &rig,
            &document(1, "2", vec![listed("2", &two.artifact, &url)]),
        );
        let list = Arc::new(list);
        let restarted = InstallStore::new(rig.temp.path().canonicalize().unwrap());
        restarted.start_or_join(CC, eligible(&list), list).unwrap();
        assert_eq!(finished(&restarted).await, None, "selected: {selected}");
        bounded(transfer).await.unwrap();
        ready_path(&restarted, "2");
    }
}

/// The computer stopped between the record and the rename, and the person asks for the
/// install again before anything cleaned up.
#[tokio::test]
async fn install_job_downloads_a_recorded_but_unpublished_version_again() {
    let rig = Rig::new();
    rig.old_selection();
    let fixture = tempfile::tempdir().unwrap();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
    let (url, transfer) = serve(bytes.clone()).await;
    let two = target("2", url, "tgz", ENTRY, &bytes);
    let mut job = rig
        .begin(CC, two.clone())
        .unwrap()
        .download_and_stage(|_| ())
        .await
        .unwrap();
    bounded(transfer).await.unwrap();
    job.record_placement(|| Ok(two.clone())).unwrap();
    job.simulate_stop();

    let (url, transfer) = serve(bytes.clone()).await;
    let (list, _) = client(
        &rig,
        &document(1, "2", vec![listed("2", &two.artifact, &url)]),
    );
    let list = Arc::new(list);
    let restarted = InstallStore::new(rig.temp.path().canonicalize().unwrap());
    restarted.start_or_join(CC, eligible(&list), list).unwrap();
    assert_eq!(finished(&restarted).await, None);
    bounded(transfer).await.unwrap();
    ready_path(&restarted, "2");
    let state = restarted.layout(CC).read().unwrap();
    assert_eq!(state.rollback.as_deref(), Some("1"));
    assert_eq!(leftovers(&restarted), [""; 0]);
}

fn leftovers(store: &InstallStore) -> Vec<String> {
    let names = store.layout(CC).names().unwrap();
    names
        .into_iter()
        .map(|name| name.into_string().unwrap())
        .filter(|name| name.starts_with(".install-") && name != ".install-state.json")
        .collect()
}

/// A stop before any record leaves the unpacked files and the work folder. Only the start
/// of the module may delete them, and never those of an install that runs.
#[tokio::test]
async fn install_start_removes_leftovers_but_not_a_running_install() {
    let rig = Rig::new();
    rig.old_selection();
    let harness = rig.store.layout(CC).child("");
    let work = format!(".install-work-{}", uuid::Uuid::new_v4());
    fs::create_dir(harness.join(&work)).unwrap();
    std::os::unix::fs::symlink(rig.temp.path(), harness.join(&work).join("link")).unwrap();
    let foreign = [".install-notes", "notes"];
    for name in foreign {
        fs::create_dir(harness.join(name)).unwrap();
    }
    let fixture = tempfile::tempdir().unwrap();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2 (Claude Code)"));
    let (url, transfer) = serve(bytes.clone()).await;
    let job = rig
        .begin(CC, target("2", url, "tgz", ENTRY, &bytes))
        .unwrap()
        .download_and_stage(|_| ())
        .await
        .unwrap();
    bounded(transfer).await.unwrap();
    let before = leftovers(&rig.store);
    assert_eq!(before.len(), 3, "{before:?}");

    rig.store.recover_at_start(true);
    assert_eq!(leftovers(&rig.store), before, "the install still runs");

    job.simulate_stop();
    let restarted = InstallStore::new(rig.temp.path().canonicalize().unwrap());
    restarted.recover_at_start(true);
    assert_eq!(leftovers(&restarted), [".install-notes"]);
    assert!(foreign.iter().all(|name| harness.join(name).is_dir()));
    assert!(rig.temp.path().exists(), "a link was followed");
    ready_path(&restarted, "1");
}

#[tokio::test]
async fn install_job_reselection_uses_its_own_probe_even_when_pinned() {
    for pinned in [false, true] {
        let rig = Rig::new();
        rig.old_selection();
        let fixture = tempfile::tempdir().unwrap();
        let executable = native_fixture(fixture.path(), "9 (Claude Code)");
        let bytes = tar_file(ENTRY, &executable);
        let endpoint = listener().await;
        let url = format!(
            "http://{}/should-not-download",
            endpoint.local_addr().unwrap()
        );
        let candidate = target("2", url.clone(), "tgz", ENTRY, &bytes);
        place(&rig, &candidate, &executable).simulate_stop();
        let layout = rig.store.layout(CC);
        let identity = layout.read().unwrap().versions["2"].directory;
        let pin = pinned.then(|| rig.store.pin_carried(CC, "2", identity).unwrap());
        let (list, _) = client(
            &rig,
            &document(1, "2", vec![listed("2", &candidate.artifact, &url)]),
        );
        let list = Arc::new(list);

        rig.store.start_or_join(CC, eligible(&list), list).unwrap();
        assert_failed(
            finished(&rig.store).await,
            "reported \"9\", expected \"2\"",
            None,
        );
        ready_path(&rig.store, "1");
        assert_eq!(fs::read(layout.child("2").join(ENTRY)).unwrap(), executable);
        assert_eq!(layout.read().unwrap().versions["2"].directory, identity);
        assert!(time::timeout(Duration::from_millis(50), endpoint.accept())
            .await
            .is_err());
        drop(pin);
    }
}

/// Another process of the module, as during a restart, puts its own folder and record of the
/// same version in place between this job's probe and its switch. This job verified another
/// folder, so it neither selects that one nor removes it.
#[tokio::test]
async fn install_job_does_not_select_a_folder_another_process_put_in_place() {
    for (reselect, reason) in [
        (false, "job's candidate was not published"),
        (true, "replaced after probing"),
    ] {
        let rig = Rig::new();
        rig.old_selection();
        let fixture = tempfile::tempdir().unwrap();
        let executable = native_fixture(fixture.path(), "2 (Claude Code)");
        let bytes = tar_file(ENTRY, &executable);
        let (url, transfer) = serve(bytes.clone()).await;
        let two = target("2", url.clone(), "tgz", ENTRY, &bytes);
        let boundary = if reselect {
            place(&rig, &two, &executable).simulate_stop();
            transfer.abort();
            Boundary::Reselection
        } else {
            Boundary::Published
        };
        let (list, _) = client(
            &rig,
            &document(1, "2", vec![listed("2", &two.artifact, &url)]),
        );
        let list = Arc::new(list);
        let (hook, arrived, release) = pause(boundary);
        start_or_join(&rig.store, CC, eligible(&list), list, Some(hook)).unwrap();
        bounded(arrived).await.unwrap();

        let layout = rig.store.layout(CC);
        let folder = layout.child("2");
        let probed = layout.child_id("2").unwrap().unwrap();
        // The probed folder stays on disk, so its number can't be given out again.
        fs::rename(&folder, rig.temp.path().join("probed")).unwrap();
        let entry = folder.join(ENTRY);
        fs::create_dir_all(entry.parent().unwrap()).unwrap();
        fs::write(&entry, &executable).unwrap();
        fs::set_permissions(&entry, fs::Permissions::from_mode(0o700)).unwrap();
        let theirs = layout.child_id("2").unwrap().unwrap();
        assert_ne!(theirs, probed);
        let mut state = layout.read().unwrap();
        state.versions.get_mut("2").unwrap().directory = theirs;
        layout.write(&state).unwrap();

        release.send(()).unwrap();
        assert_failed(
            finished(&rig.store).await,
            reason,
            (!reselect).then_some(bytes.len()),
        );
        ready_path(&rig.store, "1");
        assert_eq!(json!(layout.read().unwrap()), json!(state));
        assert_eq!(layout.child_id("2").unwrap(), Some(theirs));
        assert_eq!(fs::read(entry).unwrap(), executable);
    }
}

#[tokio::test]
async fn install_job_broken_outgoing_selection_is_not_promoted_on_reselection() {
    let rig = Rig::new();
    rig.old_selection();
    let fixture = tempfile::tempdir().unwrap();
    let executable = native_fixture(fixture.path(), "2 (Claude Code)");
    let bytes = tar_file(ENTRY, &executable);
    let endpoint = listener().await;
    let url = format!(
        "http://{}/should-not-download",
        endpoint.local_addr().unwrap()
    );
    let candidate = target("2", url.clone(), "tgz", ENTRY, &bytes);
    place(&rig, &candidate, &executable).simulate_stop();
    let pin = rig
        .store
        .selected(CC, SelectionMode::Launch)
        .unwrap()
        .unwrap()
        .guard;
    let (list, _) = client(
        &rig,
        &document(
            1,
            "2",
            vec![
                listed("2", &candidate.artifact, &url),
                json!({"version":"1", "label":"known_broken", "reason":"outgoing fixture is broken"}),
            ],
        ),
    );
    let list = Arc::new(list);
    rig.store.start_or_join(CC, eligible(&list), list).unwrap();
    assert_eq!(finished(&rig.store).await, None);
    assert!(time::timeout(Duration::from_millis(50), endpoint.accept())
        .await
        .is_err());
    let layout = rig.store.layout(CC);
    assert!(
        layout.child("1").exists(),
        "the carried pin must protect the extra"
    );
    assert_eq!(layout.read().unwrap().rollback, None);
    drop(pin);
    let restarted = InstallStore::new(rig.temp.path().canonicalize().unwrap());
    restarted.recover(CC).unwrap();
    ready_path(&restarted, "2");
    assert!(!layout.child("1").exists());
}

/// A virus scanner on Windows opens each new file, and the folder can't be renamed meanwhile.
#[tokio::test(start_paused = true)]
async fn an_install_waits_for_a_file_in_use_and_holds_up_nobody() {
    use std::sync::atomic::Ordering::SeqCst;

    let staged = |rig: &Rig| {
        let two = target("2", String::new(), "tgz", ENTRY, b"two");
        let mut job = rig.begin(CC, two.clone()).unwrap();
        let entry = job.create_stage().unwrap().join(ENTRY);
        fs::create_dir(entry.parent().unwrap()).unwrap();
        fs::write(&entry, "two").unwrap();
        job.record_placement(|| Ok(two)).unwrap();
        job
    };
    let rig = Rig::new();
    let mut job = staged(&rig);
    rig.store.0.held.store(5, SeqCst);
    let free = async {
        loop {
            assert!(rig.store.try_lock(CC).is_ok(), "a start would have to wait");
            time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        published = job.publish_patiently() => published.unwrap(),
        () = free => unreachable!(),
    }
    assert!(rig.store.layout(CC).child("2").join(ENTRY).is_file());
    drop(job);

    // It gives up after some seconds.
    let rig = Rig::new();
    let mut job = staged(&rig);
    rig.store.0.held.store(usize::MAX, SeqCst);
    let begun = time::Instant::now();
    let refused = job.publish_patiently().await.unwrap_err();
    assert_eq!(begun.elapsed().as_secs(), 5);
    assert_eq!(refused.kind, ErrorCode::InstallFailed);
}
