//! Pi's on-demand host in the private-daemon kit. There are no listed heads here:
//! the first runner send launches Pi with the case's plan and model.

use std::path::{Path, PathBuf};
use std::process::Command;

use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::baseline::Baseline;
use serde_json::{json, Value};

use super::rig::{error, json_file, private_dir};

const AUTH_FIXTURE: &str = "home/auth/@cortexkit/pi-anthropic-auth";
const MESSAGES_PROVIDER: &str = "conformance-messages";

pub fn model_provider(case: &str) -> &'static str {
    // Chat Completions joins adjacent text deltas into one part. The pagination
    // fixture needs separate blocks to give the descriptor fallback a real tie.
    if case == "media_descriptors_stable_across_pages" {
        MESSAGES_PROVIDER
    } else {
        "conformance"
    }
}

pub fn runner_commands(root: &Path, name: &str) -> Result<Vec<String>, HarnessError> {
    let session = super::native::session(root, name)?;
    let native = session["launch"]["native_id"]
        .as_str()
        .filter(|id| {
            !id.is_empty()
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        .ok_or_else(|| error("recorded Pi session has no native id"))?;
    let file = root
        .join(AUTH_FIXTURE)
        .join(format!("{native}.commands.json"));
    let raw = std::fs::read(&file).map_err(|why| {
        error(format!(
            "reading Pi command inventory {}: {why}",
            file.display()
        ))
    })?;
    let menu = serde_json::from_slice(&raw).map_err(error)?;
    let baseline: Baseline = serde_json::from_value(session["baseline"].clone()).map_err(error)?;
    super::native::runner_command_names(&menu, &baseline.user_commands)
}

pub fn executable() -> PathBuf {
    let path =
        PathBuf::from(std::env::var_os("PI_BIN").expect("PI_BIN names the pinned Pi binary"));
    let path = path
        .canonicalize()
        .expect("PI_BIN resolves to the Pi binary");
    let version = Command::new(&path).arg("--version").output().unwrap();
    assert!(version.status.success());
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../pi-extension/thalamus/package.json"
    ))
    .unwrap();
    let pinned_pi = manifest["devDependencies"]["@earendil-works/pi-coding-agent"]
        .as_str()
        .unwrap();
    assert_eq!(String::from_utf8(version.stdout).unwrap().trim(), pinned_pi);
    path
}

pub fn config(pi: &Path) -> Value {
    let node = std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .find(|dir| dir.join("node").is_file())
        .expect("node on PATH")
        .canonicalize()
        .unwrap();
    json!({"format": 2, "pi": {"hosted_heads": {
        "pi": pi, "node": node,
        "env": {"PI_OFFLINE":"1", "PI_SKIP_VERSION_CHECK":"1", "PI_TELEMETRY":"0"}
    }}})
}

pub fn stage(root: &Path, repo: &Path, address: &str) -> Result<(), HarnessError> {
    let identity = thalamus_harness_module::supervisor_build_identity();
    let mut parts = identity.rsplit(':');
    let state = parts.next();
    let revision = parts.next().filter(|sha| sha.len() == 40);
    let Some(revision) = revision.filter(|_| state == Some("clean")) else {
        return Err(error(
            "hosted Pi needs a clean build to select its staged extension",
        ));
    };
    stage_build(root, repo, address, &revision[..9])
}

fn stage_build(root: &Path, repo: &Path, address: &str, commit: &str) -> Result<(), HarnessError> {
    let data = root.join("data/cortexkit/thalamus-harness");
    let agent = data.join("pi-sessions-agent");
    private_dir(&agent)?;
    let installed = data.join(format!("pi-extension-{commit}"));
    if !installed.is_symlink() {
        std::os::unix::fs::symlink(
            repo.join("pi-extension/thalamus")
                .canonicalize()
                .map_err(error)?,
            installed,
        )
        .map_err(error)?;
    }

    // The stand-in places plan notes on the kit's loopback requests without using
    // real credentials. The hosted lookup expects the anthropic-auth package name.
    let auth = root.join(AUTH_FIXTURE);
    let user_agent = root.join("home/.pi/agent");
    private_dir(&auth)?;
    private_dir(&user_agent)?;
    json_file(
        &user_agent.join("settings.json"),
        &json!({"packages":[auth]}),
    )?;
    json_file(
        &auth.join("package.json"),
        &json!({
            "name":"@cortexkit/pi-anthropic-auth", "type":"module", "pi":{"extensions":["./index.js"]}
        }),
    )?;
    std::fs::write(
        auth.join("index.js"),
        include_str!("pi-plan-notes-auth.mjs"),
    )
    .map_err(error)?;
    // The module refuses a shared agent folder whose auth.json holds anything but
    // anthropic-auth's vault placeholder, so stage exactly the one it writes itself.
    json_file(
        &agent.join("auth.json"),
        &json!({
            "anthropic":{"type":"api_key","key":"common-auth-placeholder.anthropic"}
        }),
    )?;
    json_file(
        &agent.join("settings.json"),
        &json!({
            "defaultProvider": "conformance", "defaultModel": "script-0",
            "compaction": {"enabled": false}, "cacheWarming": "off", "retry": {"enabled": false}
        }),
    )?;
    let loopback_model = |id: String, input: &[&str]| {
        // Pi's loopback requests carry the session id so the rig can distinguish
        // a fork's request from its head's without looking at either prompt.
        json!({"id":id, "name":id, "input":input, "reasoning":false,
            "contextWindow":1048576, "maxTokens":32768,
            "compat":{"sendSessionAffinityHeaders":true}})
    };
    // The attachment cases switch the scripted request to a media or text-only twin.
    let models: Vec<_> = (0..1024)
        .flat_map(|n| {
            [
                ("", &["text"][..]),
                ("-media", &["text", "image"][..]),
                ("-text", &["text"][..]),
            ]
            .into_iter()
            .map(move |(suffix, input)| loopback_model(format!("script-{n}{suffix}"), input))
        })
        .collect();
    let messages_models: Vec<_> = (0..1024)
        .map(|n| loopback_model(format!("script-{n}"), &["text"]))
        .collect();
    json_file(
        &agent.join("models.json"),
        &json!({"providers":{
            "conformance":{"baseUrl":format!("http://{address}/v1"),
                "api":"openai-completions", "apiKey":"local-test-only", "models":models},
            (MESSAGES_PROVIDER):{"baseUrl":format!("http://{address}"),
                "api":"anthropic-messages", "apiKey":"local-test-only", "models":messages_models}
        }}),
    )
}

#[test]
fn pi_stages_on_demand_settings_and_no_listed_heads() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    stage_build(dir.path(), &repo, "127.0.0.1:8172", "012345678").unwrap();
    let data = dir.path().join("data/cortexkit/thalamus-harness");
    assert!(!data.join("hosted-heads").exists());
    assert!(data.join("pi-extension-012345678/index.ts").is_file());
    let read = |file: &str| -> Value {
        serde_json::from_slice(&std::fs::read(data.join("pi-sessions-agent").join(file)).unwrap())
            .unwrap()
    };
    let settings = read("settings.json");
    let models = read("models.json");
    let provider = &models["providers"][settings["defaultProvider"].as_str().unwrap()];
    assert_eq!(provider["baseUrl"], "http://127.0.0.1:8172/v1");
    assert_eq!(provider["models"][0]["id"], settings["defaultModel"]);
    assert_eq!(
        provider["models"][0]["compat"]["sendSessionAffinityHeaders"],
        true
    );
    assert_eq!(settings["compaction"]["enabled"], false);

    let messages = &models["providers"][model_provider("media_descriptors_stable_across_pages")];
    assert_eq!(messages["api"], "anthropic-messages");
    assert_eq!(messages["baseUrl"], "http://127.0.0.1:8172");
    assert_eq!(messages["models"][38]["id"], "script-38");
    for ordinary_case in [
        "",
        "media_descriptors_part_keys",
        "media_refs_media_are_refs",
    ] {
        assert_eq!(
            Some(model_provider(ordinary_case)),
            settings["defaultProvider"].as_str()
        );
    }
}

#[test]
fn pi_stages_both_attachment_model_variants() {
    let dir = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    stage_build(dir.path(), &repo, "127.0.0.1:8172", "012345678").unwrap();
    let file = dir
        .path()
        .join("data/cortexkit/thalamus-harness/pi-sessions-agent/models.json");
    let catalog: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    let models = catalog["providers"]["conformance"]["models"]
        .as_array()
        .unwrap();
    for (id, input) in [
        ("script-38-media", json!(["text", "image"])),
        ("script-38-text", json!(["text"])),
    ] {
        let model = models.iter().find(|model| model["id"] == id);
        assert_eq!(model.map(|model| &model["input"]), Some(&input), "{id}");
    }
}
