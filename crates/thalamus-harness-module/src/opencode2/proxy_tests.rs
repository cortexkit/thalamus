//! What a server is started with on a computer that has a proxy.

use super::*;
use crate::upstream_tls::proxy_tests::{files_naming, in_a_process_of_its_own};

/// The server gets each variable once, and the server on this network that its settings name
/// stays reachable. Another proxy makes no other launch, and the proxy's password stands in the
/// server's variables alone. The stand-in server is a shell script, so not on Windows.
#[test]
fn a_server_is_started_with_the_computers_proxy_which_counts_for_no_restart() {
    let name = "opencode2::proxy_tests::\
                a_server_is_started_with_the_computers_proxy_which_counts_for_no_restart";
    let settings = [
        ("https_proxy", "http://name:pass-word@one.example:3128"),
        ("NO_PROXY", "corp.example"),
    ];
    if in_a_process_of_its_own(name, &settings) {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let executable = root.join("opencode");
    thalamus_harness::test_support::write_executable(
        &executable,
        b"#!/bin/sh\nprintf 'opencode v2.6.7\\n'\n".as_slice(),
    )
    .unwrap();
    let plugin = root.join("plugin");
    std::fs::create_dir(&plugin).unwrap();
    std::fs::write(plugin.join("index.ts"), b"export {}\n").unwrap();
    let config = Config {
        fork_tools: false,
        worker_server: false,
        drain_max_minutes: crate::config::default_drain_max_minutes(),
        executable,
        plugin,
        loader: None,
        providers: json!({"provider": {"near": {"options": {
            "baseURL": "http://192.168.1.5:11434/v1"
        }}}}),
        hosts: Default::default(),
    };
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(ledger, config, &root));
    host.seams.launch_spec.set(Mutex::new(None)).unwrap();
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().unwrap();
    let start = || {
        let stopped = runtime.block_on(host.start_server()).unwrap_err();
        assert_eq!(stopped["error"], "test_launch_captured", "{stopped}");
        let captured = host.seams.launch_spec.get().unwrap();
        let spec = captured.lock().unwrap().take().unwrap();
        spec
    };

    let mut first = start();
    let proxies: Vec<_> = first
        .env
        .iter()
        .filter(|(name, _)| name.to_lowercase().ends_with("_proxy"))
        .map(|(name, value)| (&**name, &**value))
        .collect();
    assert_eq!(
        proxies,
        [
            ("HTTPS_PROXY", "http://name:pass-word@one.example:3128"),
            (
                "NO_PROXY",
                "corp.example,localhost,127.0.0.1,::1,192.168.1.5"
            ),
        ]
    );
    std::env::set_var("https_proxy", "http://two.example:3128");
    let second = start();
    assert_eq!(second.env["HTTPS_PROXY"], "http://two.example:3128");
    assert_eq!(first.launch_digest, second.launch_digest);

    first.env.clear();
    assert!(!format!("{first:?}").contains("pass-word"));
    assert_eq!(files_naming(&root, "pass-word"), Vec::<PathBuf>::new());
}
