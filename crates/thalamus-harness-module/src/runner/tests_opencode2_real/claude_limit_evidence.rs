use crate::{
    compaction::client::{Error as TransportError, Transport},
    config::LaunchConfig,
    holder_launch::compat::Compat,
    model_facts::Refresh,
};
use serde_json::{json, Value};
use std::{
    ffi::OsStr,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use thalamus_harness_runner::runner::effort_catalog::{Catalog, Status, VersionObserver};

pub(crate) const MODEL: &str = "claude-opus-5-6";
pub(crate) const FULL_ID: &str = "anthropic/claude-opus-5-6";
pub(crate) const CONTEXT: u64 = 250_000;
pub(crate) const OUTPUT_A: u64 = 4_096;
pub(crate) const OUTPUT_B: u64 = 8_192;

fn catalog_reply(version: i64, output: u64) -> Value {
    json!({
        "source": "models.dev", "catalog_version": version, "resolved_at_ms": now(),
        "models": {FULL_ID: {"limit.context": CONTEXT, "limit.output": output}}
    })
}

pub(crate) fn publish(root: &Path, version: i64, output: u64) -> crate::model_facts::Paths {
    let scratch = tempfile::tempdir().unwrap();
    let catalog = scratch.path().join("catalog");
    fs::create_dir(&catalog).unwrap();
    let base = scratch.path().join("base.json");
    // Render the plugin facts without projecting them into an OpenCode provider.
    // Pi ignores this list, and the OpenCode test supplies its own separately.
    let list = json!({"probe": {"id": "probe", "name": "Probe", "env": [], "models": {}}});
    for (file, value) in [
        (
            catalog.join("ordinary.json"),
            catalog_reply(version, output),
        ),
        (base.clone(), list),
    ] {
        fs::write(file, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let out = crate::model_facts::folder(root);
    let args = [
        OsStr::new("render"),
        OsStr::new("--catalog"),
        catalog.as_os_str(),
        OsStr::new("--base"),
        base.as_os_str(),
        OsStr::new("--out"),
        out.as_os_str(),
    ];
    assert_eq!(crate::model_facts::run(args.map(OsStr::to_owned).into()), 0);
    crate::model_facts::cached(root, &crate::catalog_trust::Checker::open(root)).unwrap()
}

struct CatalogReply(Value);

#[async_trait::async_trait]
impl Transport for CatalogReply {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["name"], "catalog.get");
        Ok(serde_json::to_vec(&self.0).unwrap())
    }
}

pub(crate) async fn refresh(root: &Path, config: Arc<LaunchConfig>, compat: &Arc<Compat>) {
    let version = 43;
    let catalog = Catalog::new(Arc::new(CatalogReply(catalog_reply(version, OUTPUT_B))));
    let mut refresh = Refresh::new(root.to_owned(), config, compat, &catalog).unwrap();
    // A real version observer installs the new files, including the stable Pi file
    // that an already running Pi was given. Only the catalog's answer is a fixture.
    refresh
        .check(
            &catalog,
            Some(Status {
                version,
                incomplete: false,
                trust: None,
            }),
        )
        .await;
}

pub(crate) struct Evidence {
    file: Option<PathBuf>,
    record: Value,
}

impl Evidence {
    pub(crate) fn new(host: &str, model: &str) -> Self {
        let file = std::env::var_os("THALAMUS_MODEL_FACTS_EVIDENCE_DIR").map(|folder| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(folder)
                .join(format!("{host}.json"))
        });
        Self {
            file,
            record: json!({"host": host, "model": model, "observations": []}),
        }
    }

    pub(crate) fn facts(&mut self, phase: &str, file: &Path) -> Value {
        // These files contain only the synthetic catalog rows. Never record the path,
        // launch environment, request headers, or the rest of the host's model list.
        let facts: Value = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
        self.record["facts"][phase] = json!({"at_unix_ms": now(), "file": facts});
        self.write();
        facts
    }

    pub(crate) fn observed(&mut self, phase: &str, pid: Option<u32>, limits: Option<(u64, u64)>) {
        let limits = limits.map(|(context, output)| json!({"context": context, "output": output}));
        let observation = json!({
            "phase": phase, "pid": pid, "limit": limits, "at_unix_ms": now()
        });
        self.record["observations"]
            .as_array_mut()
            .unwrap()
            .push(observation.clone());
        eprintln!(
            "{} {}: {observation}",
            self.record["host"], self.record["model"]
        );
        self.write();
    }

    pub(crate) fn request(&mut self, phase: &str, max_tokens: Option<u64>) {
        self.record["requests"][phase] = json!({"at_unix_ms": now(), "max_tokens": max_tokens});
        self.write();
    }

    fn write(&self) {
        if let Some(file) = &self.file {
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, serde_json::to_vec_pretty(&self.record).unwrap()).unwrap();
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}
