//! The agent runs as several processes: one that talks to the module, and the workers it
//! starts. None of them outlives the chat's agent, however that ends.
use super::restart::Life;
use super::steers::session_of;
use super::*;
use crate::runner::Binding;
use thalamus_harness::process_identity::{proven_gone, read_identity, ProcessIdentity};

/// The running processes of the chat's agent. The agent's log names the workers.
pub(super) fn processes(module: &Module, binding: &Binding) -> Vec<ProcessIdentity> {
    let folder = session_of(module, binding).folder.clone();
    let front = crate::claude_code::process::earlier_launch(&folder)
        .unwrap()
        .expect("the agent was started");
    let logs = process::home(&folder).join(".gemini/antigravity-cli/log");
    let log = std::fs::read_dir(logs)
        .unwrap()
        .map(|file| file.unwrap().path())
        .find(|file| {
            let name = file.file_name().unwrap().to_str().unwrap();
            name.starts_with("acp-front-") && name.ends_with(&format!("-{}.log", front.pid))
        })
        .expect("the agent's log");
    let log = std::fs::read_to_string(log).unwrap();
    let mut found = vec![front];
    for line in log.lines().filter(|line| line.contains("started worker")) {
        let (_, pid) = line.rsplit_once("(pid ").expect("the worker's process id");
        let pid = pid.trim_end().trim_end_matches(')').parse().unwrap();
        found.push(read_identity(pid).unwrap().expect("the worker runs"));
    }
    assert_eq!(found.len() as u64, 1 + MCP_CONNECTIONS, "{log}");
    assert!(!found.iter().any(proven_gone), "{found:?}");
    found
}

/// A chat waits for its next message with its agent running. The module's end takes every
/// process of the agent along, in order or not, and the chat goes on in the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_leaves_no_process_behind() {
    let rig = Rig::new();
    let binding = rig.binding();
    let mut before = 0;
    for (id, in_order) in [("first", true), ("second", false), ("third", true)] {
        let life = Life::start(&rig, None).await;
        let run = life.module.start_run(&binding, id, "Hello.").await;
        let status = settle(&life.module.runner, &binding, &run, 60).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let request = planners_from(&rig, 0).pop().unwrap();
        let said = request["contents"].as_array().unwrap().len();
        assert!(said > before, "{id}: the chat started over: {request}");
        before = said;
        let agent = processes(&life.module, &binding);
        if in_order {
            life.stop().await;
            assert!(agent.iter().all(proven_gone), "{id}: {agent:?}");
        } else {
            life.crash(&binding).await;
            tokio::time::timeout(Duration::from_secs(10), async {
                while !agent.iter().all(proven_gone) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{id}: a process is left of {agent:?}"));
        }
    }
}
