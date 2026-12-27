//! Placement decisions with a real held host and an active turn under the daemon.
use super::*;

pub(super) fn no_tools_plan() -> Value {
    let mut plan: Value =
        serde_json::from_str(include_str!("../fixtures/fetch-plan-v1/broca-worker.json")).unwrap();
    plan["tool_items"] = json!([]);
    plan["system_text_items"] = json!([]);
    // The private core owns the session and must be explicitly admitted to fork it.
    plan["fork_callers"] = json!(["prefrontal-core"]);
    plan["composition"]["providers"] = json!([]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

pub(super) fn config(mock: &Mock) -> Value {
    json!({"opencode2": {
        "executable": staged("THALAMUS_OPENCODE2_BIN", "OpenCode 2.3.0"),
        "plugin": repo().join("opencode2-plugin/thalamus"),
        "providers": {"model": "probe/probe", "enabled_providers": ["probe"],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                "options": {"baseURL": format!("http://127.0.0.1:{}/v1", mock.1), "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}}}
    }})
}

impl Rig {
    pub(super) async fn session_call(&self, session: &str, method: &str, params: Value) -> Value {
        self.session_call_for("opencode2", session, method, params)
            .await
    }

    pub(super) async fn session_call_for(
        &self,
        harness: &str,
        session: &str,
        method: &str,
        params: Value,
    ) -> Value {
        let deadline = Instant::now() + MODULE_START;
        loop {
            let reply = timeout(
                deadline.saturating_duration_since(Instant::now()),
                self.session_attempt(harness, session, method, params.clone()),
            )
            .await
            .expect("session operation exceeded its readiness bound");
            match reply {
                Ok(result) => return result,
                Err(body)
                    if matches!(body["code"].as_str(), Some("transient" | "module_warming"))
                        && Instant::now() < deadline =>
                {
                    sleep(Duration::from_millis(100)).await;
                }
                Err(body) => panic!("{method}: {body}\n{}", logs(&self.root)),
            }
        }
    }

    pub(super) async fn session_attempt(
        &self,
        harness: &str,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        let (mut stream, channel, epoch) = self.session_route(harness, session).await?;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            2,
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
        )
        .unwrap();
        write_frame(&mut stream, &frame).await.unwrap();
        timeout(Duration::from_secs(60), async {
            loop {
                let frame = match read_frame(&mut stream).await {
                    Ok(Some(frame)) => frame,
                    ended => return Err(json!({"code":"transient", "message":format!("session transport ended: {ended:?}")})),
                };
                if frame.header.channel == channel && frame.header.corr == 2 {
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    return match frame.header.ty {
                        FrameType::Response => Ok(body["result"].clone()),
                        FrameType::Error => Err(body),
                        other => panic!("unexpected session reply {other:?}: {body}"),
                    };
                }
            }
        })
        .await
        .expect("session route reply")
    }

    pub(super) async fn session_route(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<(TcpStream, u16, u32), Value> {
        let evidence = self.root.join("scope-owner.json");
        let deadline = Instant::now() + MODULE_START;
        while !evidence.exists() {
            assert!(
                Instant::now() < deadline,
                "scope owner didn't start: {}",
                logs(&self.root)
            );
            sleep(Duration::from_millis(50)).await;
        }
        let owner: Value = serde_json::from_slice(&std::fs::read(evidence).unwrap()).unwrap();
        // A chat works in the rig's own folder, unless its test made it one of its own.
        let own = self.root.join("projects").join(session);
        let folder = if own.is_dir() { &own } else { &self.root };
        let mut stream = self.control().await;
        let opened = request(
            &mut stream,
            1,
            json!({"op": "route.open",
            "target": {"kind": "management_surface", "module_id": MODULE_ID},
            "identity": {"project_root": folder, "harness": harness, "session": session},
            "consumer_identity": owner["consumer_identity"],
            "scope": {"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"not-carrier","scope_epoch":1}}),
        )
        .await.map_err(|error| serde_json::from_str::<Value>(&error)
            .unwrap_or_else(|_| json!({"code":"invalid_response", "message":error})))?;
        let channel = opened["route_channel"].as_u64().unwrap() as u16;
        let epoch = opened["route_epoch"].as_u64().unwrap() as u32;
        Ok((stream, channel, epoch))
    }

    pub(super) async fn opencode_record(&self) -> (PathBuf, HolderRecord) {
        let deadline = Instant::now() + MODULE_START;
        loop {
            if let Some(path) = find_file(&self.root.join("data"), "opencode2.json", 8) {
                if let Ok(Some(record)) = read_record(&path) {
                    if record.highest_generation > 0 && record.host.is_some() {
                        return (
                            path.parent().unwrap().parent().unwrap().to_path_buf(),
                            record,
                        );
                    }
                }
            }
            assert!(
                Instant::now() < deadline,
                "no attached OpenCode holder: {}",
                logs(&self.root)
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Pi and Claude Code"]
async fn staging_routes_protocol_skew_terminally_and_restarts_on_a_launch_or_plugin_change_without_changing_a_turn(
) {
    let mock = Mock::start();
    // Use a short root independent of TMPDIR so the vault relay can bind its Unix
    // socket. Without a grant to access the vault, staging would report replacement
    // instead of the launch-settings flag this test checks.
    let scratch = tempfile::Builder::new()
        .prefix("th-stage-")
        .tempdir_in("/tmp")
        .unwrap();
    let rig = Rig::start_binary_at(scratch.path(), config(&mock), json!({}), None).await;
    let sent = rig.session_call("staging-compatibility", "session.send", json!({
        "prompt": "HOLD_TURN", "send_id": "active", "model": {"provider": "probe", "model": "probe"},
        "plan": no_tools_plan(),
    })).await;
    let run = sent["run_id"].as_str().expect("run started");
    let deadline = Instant::now() + MODULE_START;
    loop {
        let capture = Command::new("curl")
            .args(["-fsS", &format!("http://127.0.0.1:{}/", mock.1)])
            .output()
            .unwrap();
        if String::from_utf8_lossy(&capture.stdout).contains("HOLD_TURN") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the model never received the held turn: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    let (data, before) = rig.opencode_record().await;
    assert!(
        before.relay_provisioned,
        "the held launch needs a relay grant for the launch-settings verdict: {}",
        logs(&rig.root)
    );
    assert_eq!(
        rig.session_call("staging-compatibility", "run.status", json!({"run_id":run}))
            .await["state"],
        "active"
    );
    // The candidate as staged, with its launch settings changed (a provider's key), or its
    // plugin folder another one (an empty folder here).
    let checker = |skew: bool, change: &str| {
        let mut candidate: Value =
            serde_json::from_slice(&std::fs::read(rig.root.join("harness.json")).unwrap()).unwrap();
        match change {
            "launch" => {
                candidate["opencode2"]["providers"]["provider"]["probe"]["options"]["apiKey"] =
                    json!("new")
            }
            "plugin" => {
                let other = rig.root.join("another-plugin");
                std::fs::create_dir_all(&other).unwrap();
                candidate["opencode2"]["plugin"] = json!(other);
            }
            _ => {}
        }
        let path = rig.root.join("candidate.json");
        std::fs::write(&path, candidate.to_string()).unwrap();
        let mut command = Command::new(&rig.module_exe);
        command
            .args(["stage-compatibility", "--holders"])
            .arg(holders_dir(&data))
            .arg("--data")
            .arg(&data)
            .env("XDG_CONFIG_HOME", rig.root.join("config"))
            .env("THALAMUS_HARNESS_CONFIG", path);
        if skew {
            command.env(
                "THALAMUS_TEST_HOLDER_OVERRIDE",
                json!({"serves_plugin_protocols":[]}).to_string(),
            );
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    assert_eq!(checker(false, "none")["placement"], "restart");
    // A protocol the candidate can't serve needs a terminal placement, which ends every
    // holder first; it no longer refuses the card.
    let skewed = checker(true, "launch");
    assert_eq!(skewed["placement"], "terminal", "{skewed}");
    assert_eq!(skewed["protocols"].as_array().unwrap().len(), 1, "{skewed}");
    // Other launch settings: the candidate adopts the host flagged, so a restart keeps it.
    let launch = checker(false, "launch");
    assert_eq!(launch["placement"], "restart", "{launch}");
    assert_eq!(launch["flagged"].as_array().unwrap().len(), 1, "{launch}");
    // Another plugin: the candidate's start replaces that host alone, so a restart keeps
    // every other host, and the decision names the one it replaces.
    let decision = checker(false, "plugin");
    assert_eq!(decision["placement"], "restart", "{decision}");
    assert_eq!(
        decision["replaced"].as_array().unwrap().len(),
        1,
        "{decision}"
    );
    assert!(
        decision["digests"].as_array().unwrap().is_empty(),
        "{decision}"
    );
    assert_eq!(rig.opencode_record().await.1, before);
    assert_eq!(
        read_identity(before.host.as_ref().unwrap().identity.pid).unwrap(),
        Some(before.host.unwrap().identity)
    );
    assert_eq!(
        rig.session_call("staging-compatibility", "run.status", json!({"run_id":run}))
            .await["state"],
        "active"
    );
}
