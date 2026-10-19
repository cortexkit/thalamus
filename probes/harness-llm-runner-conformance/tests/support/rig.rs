pub use super::crash::private_dir;
use super::{crash, model, native, route};
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, ScopeStamp, Trigger,
};
use cortexkit_role_llm_runner_conformance::{Capability, LlmRunnerSubject, Script};
use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeSet,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::Mutex,
    time::Duration,
};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}
fn json_file(path: &Path, value: &Value) -> Result<(), HarnessError> {
    std::fs::write(path, value.to_string()).map_err(error)
}
async fn wait_file(path: &Path) -> Result<(), HarnessError> {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .map_err(error)
}

pub struct Instance {
    pub root: PathBuf,
    daemon: Mutex<Child>,
}
impl Drop for Instance {
    fn drop(&mut self) {
        let daemon = self.daemon.get_mut().unwrap();
        unsafe {
            libc::kill(-(daemon.id() as i32), libc::SIGKILL);
        }
        let _ = daemon.wait();
    }
}
pub struct Subject {
    pub model: model::Model,
    daemon: PathBuf,
    harness: PathBuf,
    provider: PathBuf,
    opencode: PathBuf,
    repo: PathBuf,
}
impl Subject {
    pub fn new() -> Self {
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap();
        let pin = include_str!("../../../../Cargo.toml")
            .split("\n[workspace.metadata.subc-test-daemon]\n")
            .nth(1)
            .unwrap()
            .lines()
            .find(|line| line.starts_with("rev = "))
            .unwrap()
            .split('"')
            .nth(1)
            .unwrap();
        let source = std::env::var_os("THALAMUS_SUBCONSCIOUS_ROOT")
            .expect("set THALAMUS_SUBCONSCIOUS_ROOT to the private pinned checkout");
        let revision = Command::new("git")
            .arg("-C")
            .arg(source)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        assert!(revision.status.success());
        assert_eq!(
            String::from_utf8(revision.stdout).unwrap().trim(),
            pin,
            "private daemon source does not match root workspace pin"
        );
        let opencode = PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE_BIN")
                .expect("set THALAMUS_OPENCODE_BIN to private stock OpenCode 1.18.35"),
        );
        let version_root = tempfile::tempdir().unwrap();
        let version = Command::new(&opencode)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", version_root.path())
            .arg("--version")
            .output()
            .unwrap();
        assert!(version.status.success());
        assert_eq!(String::from_utf8(version.stdout).unwrap().trim(), "1.18.35");
        let daemon = ckdev_binary(PathBuf::from(
            std::env::var_os("CK_SUBC_BIN").expect("set CK_SUBC_BIN to the pinned build artifact"),
        ));
        let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        let provider = ckdev_binary(env!("CARGO_BIN_EXE_conformance-provider"));
        Self {
            model: model::Model::start(),
            daemon,
            harness,
            provider,
            opencode,
            repo,
        }
    }
    fn model(&self, session: &str) -> String {
        model::model_id(&mut self.model.shared.0.lock().unwrap(), session)
    }
    fn plan(&self, alternate: bool) -> Value {
        let composition = json!({"providers":[{"provider":"conformance-tools","tools":[{"name":"conformance_echo","capabilities":[]}]}],"step_transform_items":[]});
        json!({"tool_items":[{"provider":"conformance-tools","preset":if alternate {"alternate"} else {"conformance"},"params":{}}],"system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
    }
    async fn launch(&self, root: &Path) -> Result<Instance, HarnessError> {
        private_dir(root)?;
        for name in [
            "home",
            "config",
            "config/cortexkit",
            "runtime",
            "data",
            "cache",
            "state",
            "crash",
            "project",
        ] {
            private_dir(&root.join(name))?;
        }
        let initialized = Command::new("git")
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .args(["-c", "init.templateDir=", "init", "--quiet"])
            .arg(root.join("project"))
            .status()
            .map_err(error)?;
        if !initialized.success() {
            return Err(error("could not isolate the scratch project repository"));
        }
        let models: Map<String, Value> = (0..1024).map(|n| (format!("script-{n}"), json!({"name":format!("Script {n}"),"limit":{"context":1048576,"output":32768}}))).collect();
        let harness_config = root.join("harness.json");
        json_file(
            &harness_config,
            &json!({"allowed_roots":[root.join("project")],"executable":self.opencode,"plugin":self.repo.join("opencode-plugin/thalamus/index.mjs"),"providers":{"enabled_providers":["conformance"],"provider":{"conformance":{"npm":"@ai-sdk/openai-compatible","name":"Conformance loopback","options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused"},"models":models}}},"native_tools":{"enabled":true,"connection_file":root.join("runtime/subc-connection.json"),"project_root":root.join("project")}}),
        )?;
        let owner_env = |id: &str| json!({"CONFORMANCE_IDENTITY":root.join(format!("{id}.json"))});
        json_file(
            &root.join("config/cortexkit/subc.jsonc"),
            &json!({"version":1,"scope_authority_owners":["conformance-owner","conformance-stranger"],"storage":{"backend":"sqlite","data_home":root.join("data")},"modules":{
                "conformance-owner":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-owner")},
                "conformance-stranger":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-stranger")},
                "conformance-tools":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_WIRE_LOG":root.join("provider-wire.jsonl")}},
                "thalamus-harness":{"program":self.harness,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":harness_config,"THALAMUS_RUNNER_CRASH_DIR":root.join("crash")}}
            }}),
        )?;
        let mut command = Command::new(&self.daemon);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("SUBC_PORT", "0")
            .current_dir(root)
            .process_group(0)
            .stdout(std::fs::File::create(root.join("daemon.log")).map_err(error)?)
            .stderr(std::fs::File::create(root.join("daemon.stderr")).map_err(error)?);
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o077);
                Ok(())
            });
        }
        let instance = Instance {
            root: root.into(),
            daemon: Mutex::new(command.spawn().map_err(error)?),
        };
        wait_file(&root.join("runtime/subc-connection.json")).await?;
        wait_file(&root.join("conformance-owner.json")).await?;
        wait_file(&root.join("conformance-stranger.json")).await?;
        Ok(instance)
    }
    async fn bound(
        &self,
        instance: &Instance,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        let id = stamp
            .principal
            .strip_prefix("reserved:")
            .ok_or_else(|| error("unsupported fixture principal"))?;
        if !["conformance-owner", "conformance-stranger"].contains(&id) {
            return Err(error("unknown fixture principal"));
        }
        let consumer: Value = serde_json::from_slice(
            &std::fs::read(instance.root.join(format!("{id}.json"))).map_err(error)?,
        )
        .map_err(error)?;
        // The principal and scope in the bind are produced by the daemon, not injected into the runner.
        let request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},"identity":{"project_root":instance.root.join("project"),"harness":"opencode","session":session},"consumer_identity":consumer,"scope":{"owner":{"kind":"reserved","module_id":id},"ref":"conformance","scope_epoch":1}});
        route::Route::open(&instance.root.join("runtime/subc-connection.json"), request).await
    }
}

#[async_trait::async_trait]
impl Harness for Subject {
    type Handle = Instance;
    type Route = route::Route;
    fn declared_points(&self) -> Vec<PointDeclaration> {
        Vec::new()
    }
    async fn spawn(&self, root: &Path) -> Result<Instance, HarnessError> {
        self.launch(root).await
    }
    async fn route(
        &self,
        handle: &Instance,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        self.bound(handle, "management", stamp).await
    }
    async fn restart(&self, root: &Path) -> Result<Instance, HarnessError> {
        let _ = std::fs::remove_file(root.join("crash/arm"));
        let _ = std::fs::remove_file(root.join("crash/reached"));
        self.launch(root).await
    }
    async fn kill_at(
        &self,
        handle: Instance,
        point: &KillPoint,
        mut trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let dir = handle.root.join("crash");
        crash::arm(&dir, point.as_str())?;
        let reached = crash::reached(&dir, point.as_str());
        tokio::pin!(reached);
        let pid = tokio::select! {
            result = &mut reached => result?,
            () = &mut trigger => {
                if !dir.join("reached").exists() { return Err(error("trigger ended before the named crash point")); }
                reached.await?
            },
        };
        // Stop supervision first so it cannot race the test's same-root restart.
        crash::signal(handle.daemon.lock().unwrap().id() as i32, libc::SIGSTOP)?;
        crash::signal(pid, libc::SIGKILL)?;
        drop(handle);
        Ok(KillReport {
            point: point.clone(),
            mechanism: cortexkit_role_harness::KillMechanism::FaultHookThenProcessKill,
        })
    }
}

#[async_trait::async_trait]
impl LlmRunnerSubject for Subject {
    fn capabilities(&self) -> BTreeSet<Capability> {
        use Capability::*;
        [
            TranscriptReads,
            RunOps,
            RunStatus,
            RunCancel,
            Retract,
            Streaming,
            Queue,
            Steer,
            Interrupt,
            Adopt,
            Retention,
            HoldToolCalls,
        ]
        .into_iter()
        .collect()
    }
    fn owner_stamp(&self) -> RouteStamp {
        RouteStamp {
            principal: "reserved:conformance-owner".into(),
            scope: Some(ScopeStamp {
                owner: "reserved:conformance-owner".into(),
                scope_ref: "conformance".into(),
                scope_epoch: 1,
            }),
        }
    }
    fn stranger_stamp(&self) -> RouteStamp {
        RouteStamp {
            principal: "reserved:conformance-stranger".into(),
            scope: Some(ScopeStamp {
                owner: "reserved:conformance-stranger".into(),
                scope_ref: "conformance".into(),
                scope_epoch: 1,
            }),
        }
    }
    async fn session_route(
        &self,
        handle: &Instance,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        self.bound(handle, session, stamp).await
    }
    fn send_fields(&self, session: &str, first: bool) -> Map<String, Value> {
        if first {
            json!({"model":{"provider":"conformance","model":self.model(session)},"plan":self.plan(false)}).as_object().unwrap().clone()
        } else {
            Map::new()
        }
    }
    fn host_plan(&self, _session: &str, alternate: bool) -> Option<Map<String, Value>> {
        self.plan(alternate).as_object().cloned()
    }
    fn tool_provider_module(&self) -> String {
        "conformance-tools".into()
    }
    async fn install_script(&self, session: &str, script: Script) -> Result<(), HarnessError> {
        model::install(&self.model.shared, session, script);
        Ok(())
    }
    async fn install_attribution_fixture(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::AttributionFixture, HarnessError> {
        native::install_unattributed(&handle.root, session)
    }
    async fn tool_invocations(&self, arguments: &Value) -> usize {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .counts
            .get(&arguments.to_string())
            .copied()
            .unwrap_or(0)
    }
    async fn await_tool_call(&self, arguments: &Value) -> Result<(), HarnessError> {
        tokio::time::timeout(Duration::from_secs(60), async {
            while self.tool_invocations(arguments).await == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(error)
    }
    async fn release_tool_call(&self, arguments: &Value) -> Result<(), HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .released
            .push(arguments.to_string());
        self.model.shared.1.notify_all();
        Ok(())
    }
    fn retention_probe_params(
        &self,
        _session: &str,
        method: &str,
    ) -> Result<Option<Vec<Value>>, HarnessError> {
        if method == "harness.delete" {
            Ok(None)
        } else {
            Err(error(format!("unclassified content op {method}")))
        }
    }
    async fn pause(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
