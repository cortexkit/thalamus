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
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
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
    let data = root.clone();
    let mut launched = tokio::task::spawn_blocking(move || {
        crate::holder::launch(&data, &crate::holder::image().unwrap(), &spec)
    })
    .await
    .unwrap()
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
