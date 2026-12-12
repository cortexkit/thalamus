//! One process collects the plan-view cases before publishing a complete new set.
use crate::runner::{Binding, Refusal, Runner};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Component, PathBuf};
use std::sync::{Mutex, OnceLock};

pub(super) const CASES: [&str; 6] = [
    "01-opencode2-in-force",
    "02-opencode2-pending",
    "03-opencode2-applied",
    "04-claude-code-in-force",
    "05-no-plan",
    "06-awaiting-plan-applied",
];

struct Recording {
    dir: PathBuf,
    files: BTreeMap<String, Vec<u8>>,
    finished: bool,
}

fn recording() -> Option<&'static Mutex<Recording>> {
    let dir = std::env::var_os("THALAMUS_PLAN_VIEW_RECORD_DIR")?;
    static RECORDING: OnceLock<Mutex<Recording>> = OnceLock::new();
    Some(RECORDING.get_or_init(|| {
        let relative = PathBuf::from(dir);
        assert!(
            !relative.as_os_str().is_empty()
                && relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_))),
            "the plan-view recording folder must be relative to the repository root"
        );
        let dir = repo().join(relative);
        assert!(!dir.exists(), "{} already exists", dir.display());
        Mutex::new(Recording {
            dir,
            files: BTreeMap::new(),
            finished: false,
        })
    }))
}

fn repo() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..")
}

/// Dispatch the actual request, keeping the RESPONSE or ERROR body without reformatting.
pub(in crate::runner) async fn call_raw(
    runner: &Runner,
    binding: &Binding,
    case: &str,
) -> Result<String, Refusal> {
    let params = "{}";
    let request = format!(r#"{{"method":"session.plan_view","params":{params}}}"#);
    let reply = Box::pin(runner.dispatch(binding, request.as_bytes())).await;
    if let Some(recording) = recording() {
        assert!(CASES.contains(&case), "unknown plan-view case {case}");
        let body = match &reply {
            Ok(text) => crate::runner::runner_reply_body(text).unwrap(),
            // `wire::refusal_frame` encodes the refusal through a JSON value too.
            Err(refusal) => serde_json::to_vec(&serde_json::to_value(refusal).unwrap()).unwrap(),
        };
        let mut recording = recording.lock().unwrap();
        assert!(!recording.finished, "the plan-view set was already written");
        for (name, bytes) in [
            (format!("{case}.params.json"), params.as_bytes().to_vec()),
            (format!("{case}.reply.json"), body),
        ] {
            assert!(
                recording.files.insert(name.clone(), bytes).is_none(),
                "{name} recorded twice"
            );
        }
    }
    reply
}

pub(crate) async fn call(runner: &Runner, binding: &Binding, case: &str) -> Result<Value, Refusal> {
    call_raw(runner, binding, case)
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
}

/// What a published sample must not hold: a machine path, an email address, or the name
/// of whoever is recording. `user` is that name, from the recording machine's own
/// environment, so no person's name is written into this file.
fn private(text: &str, user: Option<&str>) -> Option<String> {
    if let Some(found) = crate::runner::tests_claude_code_real::pages::private(text) {
        return Some(found);
    }
    let lower = text.to_ascii_lowercase();
    for forbidden in ["/tmp/", "/run/", "-tmp-", "-run-"] {
        if lower.contains(forbidden) {
            return Some(forbidden.to_owned());
        }
    }
    // A two-letter account name would match ordinary words; such a name is left to the
    // path checks above, which catch it wherever it appears as a home folder.
    if let Some(user) = user.map(str::to_ascii_lowercase).filter(|u| u.len() >= 3) {
        if lower.contains(&user) {
            return Some("the recording user's name".to_owned());
        }
    }
    for (at, _) in text.match_indices('@') {
        let tail = &text[at + 1..];
        let domain: String = tail
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
            .collect();
        if domain.contains('.') && domain.chars().any(|c| c.is_ascii_alphabetic()) {
            return Some(format!("@{domain}"));
        }
    }
    None
}

fn llm_runner_version(manifest: &str) -> &str {
    manifest
        .lines()
        .filter_map(|line| line.split_once('='))
        .find(|(key, _)| key.trim() == "cortexkit-role-llm-runner")
        .and_then(|(_, pin)| pin.split('#').next())
        .and_then(|pin| pin.trim().strip_prefix("\"="))
        .and_then(|pin| pin.strip_suffix('"'))
        .expect("the workspace must pin an exact cortexkit-role-llm-runner version")
}

fn recording_readme(opencode: &str, claude: &str, workspace: &str, commit: &str) -> String {
    include_str!("plan_view_readme.md")
        .replace("__OPENCODE_VERSION__", opencode)
        .replace("__CLAUDE_CODE_VERSION__", claude)
        .replace("__LLM_RUNNER_VERSION__", llm_runner_version(workspace))
        .replace("__COMMIT__", commit)
}

/// Publish only after all six cases passed their assertions. Called last by OpenCode 2.
pub(super) fn finish(rig: &super::Rig) {
    let Some(recording) = recording() else { return };
    let mut recording = recording.lock().unwrap();
    assert!(!recording.finished, "the plan-view set was already written");
    for case in CASES {
        for suffix in ["params", "reply"] {
            let name = format!("{case}.{suffix}.json");
            assert!(
                recording.files.contains_key(&name),
                "missing plan-view case {name}; no set written"
            );
        }
    }
    let commit = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(repo())
        .output()
        .unwrap();
    assert!(commit.status.success(), "cannot name the recording commit");
    let commit = String::from_utf8(commit.stdout).unwrap();
    let opencode = super::server_api(rig, "GET", "/api/info", None);
    let readme = recording_readme(
        opencode["version"]
            .as_str()
            .expect("OpenCode server version"),
        crate::runner::tests_claude_code_real::real_claude_version(),
        include_str!("../../../../../Cargo.toml"),
        commit.trim(),
    );
    recording
        .files
        .insert("README.md".into(), readme.into_bytes());
    for (name, bytes) in &recording.files {
        let user = ["USER", "LOGNAME", "USERNAME"]
            .iter()
            .find_map(|name| std::env::var(name).ok());
        if let Some(found) = private(std::str::from_utf8(bytes).unwrap(), user.as_deref()) {
            panic!("{name} holds {found:?}; no set written");
        }
    }
    let sums: String = recording
        .files
        .iter()
        .map(|(name, bytes)| {
            format!(
                "{}  {name}\n",
                cortexkit_role_llm_runner::content_digest::sha256_hex(bytes)
            )
        })
        .collect();
    std::fs::create_dir_all(recording.dir.parent().unwrap()).unwrap();
    std::fs::create_dir(&recording.dir).expect("a set is written only into a new folder");
    for (name, bytes) in &recording.files {
        std::fs::write(recording.dir.join(name), bytes).unwrap();
    }
    std::fs::write(recording.dir.join("SHA256SUMS"), sums).unwrap();
    recording.finished = true;
    eprintln!(
        "wrote {} plan-view files to {}",
        recording.files.len() + 1,
        recording.dir.display()
    );
}

#[test]
fn plan_view_readme_names_recording_versions_and_commit() {
    let readme = recording_readme(
        "2.4.1",
        "2.1.331",
        "[workspace.dependencies]\ncortexkit-role-llm-runner = \"=0.42.7\" # exact pin",
        "snapshot-commit",
    );
    assert!(readme.contains("`session.plan_view` (llm-runner 0.42.7)"));
    assert!(readme.contains("Thalamus `snapshot-commit`"));
    assert!(readme.contains("OpenCode 2.4.1 and Claude Code 2.1.331"));
}

#[test]
fn plan_view_recording_refuses_private_content() {
    for text in [
        "/Users/me/x",
        "/home/runner/x",
        "/var/folders/x",
        "/tmp/x",
        "/run/x",
        "x@example.org",
        "@example.org",
        "written by Recorder-One",
    ] {
        assert!(private(text, Some("recorder-one")).is_some(), "{text}");
    }
    assert_eq!(
        private("You are a worker. read from aft", Some("recorder-one")),
        None
    );
    assert_eq!(private("written by Recorder-One", None), None);
}
