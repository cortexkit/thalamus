use super::*;
use crate::compaction::client::{Error as ProviderError, Transport};
use std::time::Duration;

struct Astrocyte {
    response: Mutex<Result<Value, ProviderError>>,
    calls: AtomicU64,
}
pub(super) fn covered_transport() -> Arc<dyn Transport> {
    Arc::new(Astrocyte {
        response: Mutex::new(Ok(json!({"watermark_ms":u64::MAX}))),
        calls: AtomicU64::new(0),
    })
}
#[async_trait::async_trait]
impl Transport for Astrocyte {
    async fn request(&self, body: Vec<u8>, _budget: Duration) -> Result<Vec<u8>, ProviderError> {
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"method":"watermark.get","params":{}})
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        // The reply as Astrocyte's management surface sends it: wrapped in `result`.
        self.response
            .lock()
            .unwrap()
            .clone()
            .map(|v| serde_json::to_vec(&json!({"result": v})).unwrap())
    }
}

fn configured() -> (Fixture, Arc<Astrocyte>) {
    let f = fixture();
    let astrocyte = Arc::new(Astrocyte {
        response: Mutex::new(Ok(json!({"watermark_ms":null}))),
        calls: AtomicU64::new(0),
    });
    f.runner
        .enable_billing(f._dir.path(), Some(astrocyte.clone()))
        .unwrap();
    *f.host.private_root.lock().unwrap() = Some(f._dir.path().join("opencode-sessions"));
    (f, astrocyte)
}

fn roots(f: &Fixture) -> Value {
    serde_json::from_slice(
        &std::fs::read(f._dir.path().join("opencode-sessions/roots.json"))
            .expect("roots writer must publish roots.json"),
    )
    .unwrap()
}

async fn start(f: &Fixture) -> (Binding, String, std::path::PathBuf) {
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut request = send("bill this worker", "billing");
    request["retention"] = json!(1);
    let reply = f.call(&binding, "session.send", request).await.unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    f.host.answer(&f.host.only(), "worker finished", None);
    f.call(&binding, "session.head", json!({})).await.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let path = resolved_root(f)
        .join("opencode-sessions")
        .join(&session.host.unwrap().host.id.0);
    (binding, reference, path)
}

/// The test folder as the billing writer publishes it: resolved, because on macOS the
/// temporary folder has two spellings (`/var/folders/...` and `/private/var/folders/...`)
/// and the writer canonicalizes every path it lists.
fn resolved_root(f: &Fixture) -> std::path::PathBuf {
    f._dir.path().canonicalize().unwrap()
}

#[tokio::test]
async fn roots_list_new_worker_and_stay_active_across_relaunch() {
    let (mut f, astrocyte) = configured();
    let (binding, reference, path) = start(&f).await;
    let expected = json!({"version":1,"roots":[{"path":path.join("data/opencode"),"session_ref":reference,"owner_principal":"prefrontal-core","state":"active","done_at_ms":null}]});
    assert_eq!(
        roots(&f),
        expected,
        "roots writer must publish the new worker"
    );
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let host = session.host.take();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    f.runner.publish_billing(None).unwrap();
    assert_eq!(
        roots(&f),
        expected,
        "a temporary missing host handle must not lose its declaration"
    );
    session.host = host;
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(f._dir.path().join("opencode-sessions/roots.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    f.restart();
    f.runner
        .enable_billing(f._dir.path(), Some(astrocyte))
        .unwrap();
    f.runner.recover().await.unwrap();
    assert_eq!(roots(&f), expected);
    let reply = f
        .call(
            &binding,
            "session.send",
            send("after restart", "billing-relaunch"),
        )
        .await
        .unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    assert_eq!(roots(&f), expected);
}

#[tokio::test]
async fn folder_survives_below_watermark_and_unreachable_until_recorded() {
    let (mut f, astrocyte) = configured();
    let (_, reference, path) = start(&f).await;
    let mut setup = f.runner.session(&reference).unwrap().unwrap();
    setup.launch.bootstrap.make_mut().system = Some("private worker setup".into());
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&setup, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    *astrocyte.response.lock().unwrap() =
        Ok(json!({"watermark_ms":f.clock.load(Ordering::SeqCst) + 59_999}));
    f.runner.sweep().await;
    let done = f.clock.load(Ordering::SeqCst);
    assert!(
        path.exists(),
        "folder must survive below done_at_ms + 60 seconds"
    );
    assert_eq!(roots(&f)["roots"][0]["state"], "done");
    assert_eq!(roots(&f)["roots"][0]["done_at_ms"], done);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.expired_at.is_some());
    assert!(
        session.baseline.items.is_empty(),
        "content must erase without waiting for billing"
    );
    assert!(
        session.launch.bootstrap.system.is_none(),
        "retained folder must not retain module-owned setup content"
    );
    let refusal = f
        .call(
            &owner(),
            "session.send",
            send("fresh lineage", "after-expiry"),
        )
        .await
        .unwrap_err();
    assert_eq!(
        refusal.code,
        errors::TRANSIENT,
        "billing must not make the re-admission refusal permanent"
    );
    let calls = astrocyte.calls.load(Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(
        astrocyte.calls.load(Ordering::SeqCst),
        calls,
        "receipt wakes must not create a tight watermark retry loop"
    );
    f.restart();
    f.clock.fetch_add(10_000, Ordering::SeqCst);
    f.runner
        .enable_billing(f._dir.path(), Some(astrocyte.clone()))
        .unwrap();
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":done + 59_999}));
    f.runner.sweep().await;
    assert!(
        path.exists(),
        "folder must survive below done_at_ms + 60 seconds"
    );
    assert_eq!(
        roots(&f)["roots"][0]["done_at_ms"],
        done,
        "restart must preserve the first publication timestamp"
    );
    *astrocyte.response.lock().unwrap() = Err(ProviderError::Unavailable);
    f.clock.fetch_add(60_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(
        path.exists(),
        "unreachable Astrocyte must retain the folder"
    );
    *astrocyte.response.lock().unwrap() = Ok(json!({"error":"not_a_read_source"}));
    f.clock.fetch_add(60_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(path.exists(), "refused Astrocyte must retain the folder");
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":null}));
    f.clock.fetch_add(60_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(path.exists(), "null watermark must retain the folder");
    let health = crate::health::Health::default();
    health.runner(&f.runner);
    health.connected(true);
    health.storage(None);
    assert_eq!(health.report().0, subc_protocol::session::HealthStatus::Ok);
    f.clock
        .store(done + 60_000 + 24 * 60 * 60 * 1000, Ordering::SeqCst);
    assert!(f.runner.billing_health_reason().is_some());
    assert_eq!(
        health.report().0,
        subc_protocol::session::HealthStatus::Degraded
    );
    *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":done + 60_000}));
    f.runner.sweep().await;
    assert!(
        !path.exists(),
        "covered folder must be erased through host cleanup"
    );
    assert_eq!(roots(&f)["roots"], json!([]));
    assert!(f.runner.billing_health_reason().is_none());
}

/// An Astrocyte that keeps refusing is asked once a minute, not on every one-second
/// watcher tick: a refused route was retried about twice a second for hours in
/// production. The folder stays until a watermark covers it.
#[tokio::test]
async fn a_refused_watermark_is_asked_once_a_minute() {
    let (f, astrocyte) = configured();
    let (_, _, path) = start(&f).await;
    *astrocyte.response.lock().unwrap() = Err(ProviderError::Unavailable);
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    let before = astrocyte.calls.load(Ordering::SeqCst);
    for _ in 0..59 {
        f.runner.sweep().await;
        f.clock.fetch_add(1_000, Ordering::SeqCst);
    }
    assert_eq!(
        astrocyte.calls.load(Ordering::SeqCst) - before,
        1,
        "a refused watermark was asked again within a minute"
    );
    f.clock.fetch_add(1_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(astrocyte.calls.load(Ordering::SeqCst) - before, 2);
    assert!(
        path.exists(),
        "an unreachable Astrocyte must retain the folder"
    );
}

#[tokio::test]
async fn head_is_listed_at_exact_legacy_path_and_never_done_or_deleted() {
    let (f, astrocyte) = configured();
    let (_, reference, worker) = start(&f).await;
    let head = resolved_root(&f).join("launch-head-seeded");
    std::fs::rename(&worker, &head).unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    session.host.as_mut().unwrap().host.id.0 = "launch-head-seeded".into();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    f.runner.publish_billing(None).unwrap();
    let expected = json!({"path":head.join("data/opencode"),"session_ref":reference,"owner_principal":"prefrontal-core","state":"active","done_at_ms":null});
    assert_eq!(roots(&f)["roots"], json!([expected]));
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(roots(&f)["roots"], json!([expected]));
    assert!(head.join("data/opencode/opencode.db").exists());
    assert!(
        !f.host.sessions.lock().unwrap()[&session.host.as_ref().unwrap().id.0].deleted,
        "retention must not ask the host to delete a head"
    );
    assert_eq!(astrocyte.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn legacy_worker_is_unlisted_and_retains_ungated_cleanup() {
    let (f, astrocyte) = configured();
    *f.host.private_root.lock().unwrap() = Some(f._dir.path().to_owned());
    let (binding, reference, _) = start(&f).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    let path = f._dir.path().join(&session.host.unwrap().host.id.0);
    assert_eq!(roots(&f)["roots"], json!([]));
    assert!(path.exists());
    f.runner.erase(&binding).await.unwrap();
    assert!(!path.exists());
    assert_eq!(astrocyte.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn done_timestamp_is_first_publication_after_server_exit_not_expiry() {
    let (f, _) = configured();
    start(&f).await;
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    let (entered, stopped) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *f.host.pause_next_stop.lock().unwrap() = Some((entered, released));
    let runner = f.runner.clone();
    let sweep = tokio::spawn(async move { runner.sweep().await });
    tokio::time::timeout(Duration::from_secs(10), stopped)
        .await
        .expect("retention never stopped the server")
        .unwrap();
    assert_eq!(
        roots(&f)["roots"][0]["state"],
        "active",
        "a still-stopping server may write"
    );
    f.clock.fetch_add(5_000, Ordering::SeqCst);
    release.send(()).unwrap();
    sweep.await.unwrap();
    assert_eq!(
        roots(&f)["roots"][0]["done_at_ms"],
        f.clock.load(Ordering::SeqCst)
    );
}
