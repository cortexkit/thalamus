//! The real agent, found on this computer instead of named in `config.json`: refused,
//! installed, replaced by the person's own copy, and removed.
use super::*;
use crate::harness_discovery::DiscoverableHarness::Antigravity as AGENT;
use crate::harness_ops::tests::{receive_download, respond, until, Rig as Harnesses};
use crate::harness_programs::Programs;
use flate2::{write::GzEncoder, Compression};

const HARNESS_PARAMS: &[u8] = br#"{"harness":"antigravity"}"#;

fn archive(program: &Path) -> Vec<u8> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let mut header = tar::Header::new_ustar();
    let mut program = std::fs::File::open(program).unwrap();
    header.set_mode(0o755);
    header.set_size(program.metadata().unwrap().len());
    header.set_cksum();
    tar.append_data(&mut header, "antigravity", &mut program)
        .unwrap();
    tar.into_inner().unwrap().finish().unwrap()
}

async fn refused(module: &Module, binding: &crate::runner::Binding, id: &str) -> String {
    let send = json!({"method": "session.send", "params": {"send_id": id, "prompt": "Say hello.",
        "model": {"provider": "google", "model": AGENT_MODEL}, "plan": plan()}});
    let refusal = Box::pin(module.runner.dispatch(binding, send.to_string().as_bytes()))
        .await
        .unwrap_err();
    assert_eq!(
        refusal.detail,
        Some(json!({"subject": {"harness": "antigravity"}}))
    );
    refusal.code.to_string()
}

fn removable(harnesses: &Harnesses) -> bool {
    harnesses.store().check_remove_busy(AGENT).is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_chat_goes_on_once_it_is_installed_updated_and_removed() {
    let rig = Rig::new();
    let real = rig.config.executable.clone();
    let bytes = archive(&real);
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    // The shared download helper expects this file name.
    let artifact = json!({"linux-x64": {
        "url": format!("http://{}/claude.tgz", server.local_addr().unwrap()),
        "entry": "antigravity", "kind": "tar.gz",
        "sha256": format!("{:x}", Sha256::digest(&bytes)), "bytes": bytes.len(),
    }});
    let harnesses = Harnesses::for_wire_with_list(json!({"antigravity": {
    "default": rig.config.version, "versions": [
        {"version": rig.config.version, "label": "verified", "min_level": 1, "artifacts": artifact},
        {"version": "1.0.0", "label": "known_broken", "reason": "Loses the last message"},
    ]}}));
    let programs = Programs::new(harnesses.reader.clone());
    let found = || AntigravityHost::installed(rig.ledger.clone(), programs.clone());
    let module = rig.start_host(found(), None).await;
    let binding = rig.binding();

    assert_eq!(
        refused(&module, &binding, "one").await,
        "harness_not_installed"
    );
    let broken = harnesses.script("bin/agy.exe", "echo 1.0.0");
    assert_eq!(refused(&module, &binding, "one").await, "harness_broken");
    std::fs::remove_file(broken).unwrap();
    let reference = binding.session_ref().unwrap();
    assert!(module.runner.session(&reference).unwrap().is_none());

    harnesses.reader.install(HARNESS_PARAMS).await.unwrap();
    respond(receive_download(&server).await, &bytes).await;
    tokio::time::timeout(Duration::from_secs(120), async {
        while programs.available(AGENT).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the install finished");
    let run = module.start_run(&binding, "one", "Say hello.").await;
    let ended = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let busy = harnesses.reader.remove(HARNESS_PARAMS).await.unwrap_err();
    assert_eq!(busy.code, "busy");

    // The person installs their own copy: the running agent stays, and another chat's gets
    // it. The agent asks its own file to start its worker, so this is the program itself.
    let own = harnesses.path("bin/agy.exe");
    std::fs::copy(&real, &own).unwrap();
    let mut other = rig.binding();
    other.identity.session = "antigravity-other".into();
    let run = module.start_run(&other, "two", "Say hello.").await;
    let ended = settle(&module.runner, &other, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let runs_from = |binding: &crate::runner::Binding| match module
        .runner
        .recorded_content_locator(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap()
    {
        ContentLocator::Antigravity { executable, .. } => executable,
        other => panic!("{other:?}"),
    };
    assert_eq!(runs_from(&other), own);
    assert!(runs_from(&binding).ends_with("antigravity"));
    assert!(!removable(&harnesses), "the first agent still runs");
    let before = module.call(&binding, "session.read", json!({})).await;
    module.stop().await;
    until(|| removable(&harnesses)).await;

    // Everything goes. The chats are read as before, and nothing new starts.
    harnesses.reader.remove(HARNESS_PARAMS).await.unwrap();
    std::fs::remove_file(own).unwrap();
    let layouts = programs.root().join("antigravity/step-layouts");
    for saved in std::fs::read_dir(layouts).unwrap() {
        let saved = saved.unwrap();
        println!("step layout: {} bytes", saved.metadata().unwrap().len());
        let name = saved.file_name().into_string().unwrap();
        crate::antigravity::descriptor::forget(name.strip_suffix(".json").unwrap());
    }
    let module = rig.start_host(found(), None).await;
    let after = module.call(&binding, "session.read", json!({})).await;
    assert!(!after["messages"].as_array().unwrap().is_empty(), "{after}");
    assert_eq!(after["messages"], before["messages"]);
    module.call(&binding, "role.describe", json!({})).await;
    assert_eq!(
        refused(&module, &binding, "three").await,
        "harness_not_installed"
    );
    module.stop().await;
}
