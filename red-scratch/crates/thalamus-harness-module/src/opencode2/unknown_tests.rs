//! While the shared server is Unknown, operations don't ask its holder again.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

/// A server whose holder doesn't answer is Unknown after one ask. Every later operation
/// is refused `host_unknown` at once, without asking the holder again (an operation may
/// hold its session's lock while it waits); only the watcher's own ask reaches the holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_server_refuses_operations_at_once_and_only_the_watcher_asks_again() {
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
    // A holder that takes connections and never answers, as a paused one does.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            counted.fetch_add(1, SeqCst);
            held.push(stream);
        }
    });
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let record = thalamus_holder::record::HolderRecord {
        version: thalamus_holder::record::RECORD_VERSION,
        host_id: held::HOST_ID.into(),
        holder: thalamus_holder::record::HolderEntry {
            identity,
            exe_digest: String::new(),
            protocol: thalamus_holder::protocol::HOLDER_PROTOCOL.into(),
        },
        keeper: None,
        host: None,
        control_endpoint: endpoint,
        launch_digest: String::new(),
        digest_algorithm: None,
        relay_provisioned: false,
        plugin: thalamus_holder::record::PluginEntry::default(),
        highest_generation: 0,
        instance: None,
        pi: None,
        pin: "/pin".into(),
        stopped: false,
        exit_reason: None,
        exit_status: None,
    };
    thalamus_holder::record::private_dir(&host.holders_dir).unwrap();
    thalamus_holder::record::write_record(&host.record_path(), &record).unwrap();
    host.secrets()
        .unwrap()
        .put(
            &crate::module_secrets::holder_name(held::HOST_ID),
            thalamus_holder::secret::random_hex(32).as_bytes(),
            None,
        )
        .await
        .unwrap();
    let wait = Duration::from_millis(500);
    host.set_waits(wait, Duration::from_secs(30));

    let first = host
        .client()
        .await
        .err()
        .expect("a silent holder was adopted");
    assert_eq!(first["error"], "host_unknown", "{first}");
    assert_eq!(asked.load(SeqCst), 1);
    for _ in 0..3 {
        let started = Instant::now();
        let refused = host
            .client()
            .await
            .err()
            .expect("an Unknown server was reached");
        assert_eq!(refused["error"], "host_unknown", "{refused}");
        assert!(
            started.elapsed() < wait / 2,
            "an operation waited on an Unknown server's holder: {:?}",
            started.elapsed()
        );
    }
    assert_eq!(asked.load(SeqCst), 1, "an operation asked the holder again");
    let again = host
        .reclassify()
        .await
        .err()
        .expect("a silent holder was adopted");
    assert_eq!(again["error"], "host_unknown", "{again}");
    assert_eq!(
        asked.load(SeqCst),
        2,
        "the watcher's ask didn't reach the holder"
    );
}
