use super::*;

/// An agent that lists a run's tools already isn't told that they changed, and its files stay
/// as they are. This one keeps no connection open, so telling it anything fails.
#[tokio::test]
async fn an_agent_that_lists_the_runs_tools_already_is_told_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&temp.path().join("store.db"));
    let config = Config {
        executable: Default::default(),
        version: crate::antigravity::PINNED_VERSION.into(),
        gateway: true,
    };
    let host = AntigravityHost::new(ledger, config, temp.path());
    let echo = vec![json!({"name": "echo", "input_schema": {"type": "object"}})];
    let gate = Arc::new(tools::Gate::new(echo.clone()));
    let server = mcp::Server::new();
    let token = server.admit("chat", gate.clone());
    let mut agent = tokio::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let folder = temp.path().join("chat");
    let live = Live {
        acp: acp::Connection::new(agent.stdin.take().unwrap(), agent.stdout.take().unwrap()),
        stopping: AtomicBool::new(false),
        process: AsyncMutex::new(None),
        gateway: Mutex::new(None),
        gate,
        mcp: tools::Registration {
            reference: "chat".into(),
            server,
            token,
        },
        listed: AtomicBool::new(true),
        start_text: String::new(),
        folder: folder.clone(),
        mcp_url: "http://127.0.0.1:1/mcp".into(),
        module: "/ck".into(),
        no_tools: false,
        model: RunModel {
            provider: "google".into(),
            model: "model".into(),
            variant: None,
        },
    };
    let files = process::home(&folder).join(".gemini/config");
    host.list(&live, echo.clone(), Duration::ZERO)
        .await
        .unwrap();
    assert!(!files.exists());

    process::private_dir(&files).unwrap();
    let submit = json!({"name": "submit_result", "input_schema": {"type": "object"}});
    let more = [echo, vec![submit]].concat();
    let told = host
        .list(&live, more.clone(), Duration::ZERO)
        .await
        .unwrap_err();
    assert!(told.contains("did not list the run's tools"), "{told}");
    assert_eq!(live.gate.listing(), more);
}
