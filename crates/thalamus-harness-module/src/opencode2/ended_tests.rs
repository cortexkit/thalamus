//! The shared server, when it ended while no module instance was attached, against a real
//! holder.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;
use thalamus_harness::process_identity::proven_gone;

/// A stop that ran out of time leaves the server's holder to finish stopping it alone, and
/// the holder then keeps the server's end for the next instance. That instance's first
/// call for the server learns the end from the holder, ends the server's runs by it, waits
/// for the holder to exit and starts a new server: the call is answered, not refused. No
/// server starts while the holder still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_ended_with_no_module_attached_is_followed_by_a_new_one_in_the_same_call() {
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
    // The "server" ends by itself a second after its launch, with no instance attached.
    let spec = crate::holder::LaunchSpec {
        host_id: held::HOST_ID.into(),
        kind: "test".into(),
        program: "/bin/sleep".into(),
        args: vec!["1".into()],
        env: [("PATH".to_owned(), "/usr/bin:/bin".to_owned())].into(),
        env_clear: true,
        launch_digest: "sha256:launch".into(),
        digest_algorithm: Some(crate::holder::digest::ALGORITHM.into()),
        plugin: crate::holder::record::PluginEntry {
            digest: "sha256:this-builds-plugin".into(),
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
    let server = record.host.clone().unwrap().identity;
    let holder = record.holder.identity.clone();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !proven_gone(&server) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the server ended by itself");
    assert!(
        !proven_gone(&holder),
        "the holder left before an instance learned of its server's end"
    );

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
    let reasons = Arc::new(Mutex::new(Vec::<String>::new()));
    let launches = Arc::new(AtomicUsize::new(0));
    let beside = Arc::new(AtomicUsize::new(0));
    let (seam_reasons, seam_launches, seam_beside) =
        (reasons.clone(), launches.clone(), beside.clone());
    let _ = host.seams.end_runs.set(Box::new(move |reason| {
        seam_reasons.lock().unwrap().push(reason);
        Box::pin(async { Ok(()) })
    }));
    let _ = host.seams.launch.set(Box::new(move || {
        seam_launches.fetch_add(1, SeqCst);
        if !proven_gone(&holder) {
            seam_beside.fetch_add(1, SeqCst);
        }
        Ok(Arc::new(
            Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: "http://127.0.0.1:9/".into(),
                password: "unused".into(),
            })
            .unwrap(),
        ))
    }));

    if let Err(refused) = host.client().await {
        panic!("the call that found the ended server was refused: {refused}");
    }
    assert_eq!(
        *reasons.lock().unwrap(),
        [crate::runner::held_ends::reason_of(Some(
            crate::holder::record::ExitReason::HostExited
        ))],
        "the ended server's runs weren't ended once, by its holder's reason"
    );
    assert_eq!(launches.load(SeqCst), 1, "no new server started");
    assert_eq!(
        beside.load(SeqCst),
        0,
        "a new server started while the ended one's holder still ran"
    );
    assert!(host.unknown().is_none(), "{:?}", host.unknown());
}

/// An ending recorded for a holder that isn't proven gone ends nothing: the server stays
/// Unknown, as when a holder doesn't answer, its runs stay open, no caller is handed the
/// server, and the ending stays recorded for a later reach.
#[tokio::test]
async fn an_ending_whose_holder_isnt_proven_gone_ends_nothing() {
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
            providers: json!({}),
            hosts: Default::default(),
            loader: None,
        },
        &root,
    ));
    let ends = Arc::new(AtomicUsize::new(0));
    let seam_ends = ends.clone();
    let _ = host.seams.end_runs.set(Box::new(move |_reason| {
        seam_ends.fetch_add(1, SeqCst);
        Box::pin(async { Ok(()) })
    }));
    let _ = host.seams.launch.set(Box::new(|| {
        Ok(Arc::new(
            Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: "http://127.0.0.1:9/".into(),
                password: "unused".into(),
            })
            .unwrap(),
        ))
    }));
    // This process stands for the holder: it runs.
    let running = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let recorded = ending::Ending {
        holder: running,
        reason: crate::runner::held_ends::HOST_GONE_AT_START.into(),
    };
    ending::record(&host.ending_path(), &recorded).unwrap();

    let refused = host
        .client()
        .await
        .err()
        .expect("the server was handed out");
    assert_eq!(refused["error"], "host_unknown", "{refused}");
    assert_eq!(
        ends.load(SeqCst),
        0,
        "runs ended for a holder not proven gone"
    );
    assert!(host.unknown().is_some());
    assert_eq!(
        ending::read(&host.ending_path()).unwrap(),
        Some(recorded),
        "the ending was dropped"
    );
}
