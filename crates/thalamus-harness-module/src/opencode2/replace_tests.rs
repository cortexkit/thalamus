//! The shared server, when its plugin isn't this build's, is replaced by itself at the
//! next reach, against a real holder.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

/// A server whose holder records a plugin digest other than the one this build expects is
/// attached only to stop it: its holder stops it, its runs end `plugin_replaced` once it
/// is proven gone, and a fresh server starts, all within the one reach that found it. A
/// server whose plugin is this build's isn't touched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_running_another_plugin_is_stopped_its_runs_ended_and_started_fresh() {
    let root = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(root.path()).unwrap();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        &root,
    ));
    let spec = crate::holder::LaunchSpec {
        host_id: held::HOST_ID.into(),
        kind: "test".into(),
        program: "/bin/sleep".into(),
        args: vec!["600".into()],
        env: [("PATH".to_owned(), "/usr/bin:/bin".to_owned())].into(),
        env_clear: true,
        launch_digest: "sha256:launch".into(),
        digest_algorithm: Some(crate::holder::digest::ALGORITHM.into()),
        plugin: crate::holder::record::PluginEntry {
            digest: "sha256:the-earlier-plugin".into(),
            protocols_in_use: [plugin_protocol()].into_iter().collect(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut launched = host
        .secrets()
        .unwrap()
        .launch(&root, &crate::holder::image().unwrap(), &spec)
        .await
        .expect("the holder launched");
    std::thread::spawn(move || {
        let _ = launched.child.wait();
    });
    let record = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Some(record)) = crate::holder::record::read_record(&host.record_path()) {
                if record.host.is_some() {
                    return record;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the holder recorded its server");

    let expect = |plugin: &str| {
        let mut compat = crate::holder::compat::Compat::this_build();
        compat.digests.insert(
            held::HOST_ID.into(),
            crate::holder::compat::Digests {
                algorithm: crate::holder::digest::ALGORITHM.into(),
                launch: "sha256:launch".into(),
                plugin: plugin.into(),
            }
            .into(),
        );
        compat
    };
    let reasons = Arc::new(Mutex::new(Vec::<String>::new()));
    let launches = Arc::new(AtomicUsize::new(0));
    let (seam_reasons, seam_launches) = (reasons.clone(), launches.clone());
    let _ = host.seams.end_runs.set(Box::new(move |reason| {
        seam_reasons.lock().unwrap().push(reason);
        Box::pin(async { Ok(()) })
    }));
    let _ = host.seams.launch.set(Box::new(move || {
        seam_launches.fetch_add(1, SeqCst);
        Ok(Arc::new(
            Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: "http://127.0.0.1:9/".into(),
                password: "unused".into(),
            })
            .unwrap(),
        ))
    }));

    // Its plugin is this build's: the server is adopted as it runs (here it doesn't serve,
    // so it stays Unknown), never stopped.
    host.set_compat(expect("sha256:the-earlier-plugin"));
    host.set_waits(Duration::from_secs(5), Duration::from_secs(30));
    let kept = host.client().await;
    assert!(kept.is_err(), "a server that doesn't serve was adopted");
    let server = record.host.clone().unwrap().identity;
    assert_eq!(
        thalamus_harness::process_identity::read_identity(server.pid)
            .unwrap()
            .as_ref(),
        Some(&server),
        "a server whose plugin is this build's was stopped"
    );
    assert!(reasons.lock().unwrap().is_empty());

    // The server is Unknown now, so an operation is refused at once; the watcher's own
    // ask finds it is to be replaced.
    host.set_compat(expect("sha256:this-builds-plugin"));
    let refused = host
        .client()
        .await
        .err()
        .expect("an Unknown server was asked again");
    assert_eq!(refused["error"], "host_unknown", "{refused}");
    host.reclassify()
        .await
        .expect("the server to replace wasn't replaced");
    assert!(
        thalamus_harness::process_identity::proven_gone(&server),
        "the replaced server still runs"
    );
    assert_eq!(*reasons.lock().unwrap(), ["plugin_replaced"]);
    assert_eq!(launches.load(SeqCst), 1, "no fresh server started");
}

/// A server to be replaced whose record can't be read once it was stopped (here a later
/// build's record version) isn't proven gone: no fresh server starts and its runs stay
/// open. At the end of the stop's wait it is Unknown, naming the unreadable record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_server_whose_record_cant_be_read_is_never_started_beside() {
    let root = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(root.path()).unwrap();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        &root,
    ));
    let spec = crate::holder::LaunchSpec {
        host_id: held::HOST_ID.into(),
        kind: "test".into(),
        program: "/bin/sleep".into(),
        args: vec!["600".into()],
        env: [("PATH".to_owned(), "/usr/bin:/bin".to_owned())].into(),
        env_clear: true,
        launch_digest: "sha256:launch".into(),
        digest_algorithm: Some(crate::holder::digest::ALGORITHM.into()),
        plugin: crate::holder::record::PluginEntry {
            digest: "sha256:the-earlier-plugin".into(),
            protocols_in_use: [plugin_protocol()].into_iter().collect(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut launched = host
        .secrets()
        .unwrap()
        .launch(&root, &crate::holder::image().unwrap(), &spec)
        .await
        .expect("the holder launched");
    std::thread::spawn(move || {
        let _ = launched.child.wait();
    });
    let path = host.record_path();
    let record = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Some(record)) = crate::holder::record::read_record(&path) {
                if record.host.is_some() {
                    return record;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the holder recorded its server");

    let mut compat = crate::holder::compat::Compat::this_build();
    compat.digests.insert(
        held::HOST_ID.into(),
        crate::holder::compat::Digests {
            algorithm: crate::holder::digest::ALGORITHM.into(),
            launch: "sha256:launch".into(),
            plugin: "sha256:this-builds-plugin".into(),
        }
        .into(),
    );
    host.set_compat(compat);
    host.set_waits(Duration::from_secs(5), Duration::from_secs(30));
    let _ = host.seams.stop_within.set(Duration::from_millis(500));
    let reasons = Arc::new(Mutex::new(Vec::<String>::new()));
    let launches = Arc::new(AtomicUsize::new(0));
    let (seam_reasons, seam_launches) = (reasons.clone(), launches.clone());
    let _ = host.seams.end_runs.set(Box::new(move |reason| {
        seam_reasons.lock().unwrap().push(reason);
        Box::pin(async { Ok(()) })
    }));
    let _ = host.seams.launch.set(Box::new(move || {
        seam_launches.fetch_add(1, SeqCst);
        Err(json!({"error": "a fresh server was launched"}))
    }));
    // Once the holder has exited, its record is rewritten as a later build would write it.
    let (holder, unreadable) = (record.holder.identity.clone(), path.clone());
    let _ = host.seams.after_replace_stop.set(Box::new(move || {
        let (holder, unreadable) = (holder.clone(), unreadable.clone());
        Box::pin(async move {
            let by = tokio::time::Instant::now() + Duration::from_secs(10);
            while !thalamus_harness::process_identity::proven_gone(&holder)
                && tokio::time::Instant::now() < by
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let mut later: Value =
                serde_json::from_slice(&std::fs::read(&unreadable).unwrap()).unwrap();
            later["version"] = json!(crate::holder::record::RECORD_VERSION + 1);
            std::fs::write(&unreadable, later.to_string()).unwrap();
        })
    }));

    let refused = host
        .client()
        .await
        .err()
        .expect("a replaced server whose record can't be read was reached");
    assert_eq!(refused["error"], "host_unknown", "{refused}");
    assert!(
        refused["message"]
            .as_str()
            .is_some_and(|why| why.contains("record can't be read")),
        "{refused}"
    );
    assert!(
        reasons.lock().unwrap().is_empty(),
        "the runs of a server not proven gone were ended: {:?}",
        reasons.lock().unwrap()
    );
    assert_eq!(launches.load(SeqCst), 0, "a fresh server was launched");
    assert!(host.unknown().is_some());
}
