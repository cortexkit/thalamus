//! Read the runner's model-input capture from the instance that owns the session.
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{CompactionCall, CompactionObservation};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Default)]
pub struct Captures {
    instances: Vec<PathBuf>,
    sessions: BTreeMap<String, usize>,
}

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

impl Captures {
    pub fn root_for(&self, session: &str) -> Result<PathBuf, HarnessError> {
        let instance = self
            .sessions
            .get(session)
            .ok_or_else(|| error("no instance routed for this session"))?;
        self.instances
            .get(*instance)
            .cloned()
            .ok_or_else(|| error("instance missing"))
    }

    pub fn user_commands(
        &self,
        session: &str,
        provider_calls: Vec<Value>,
    ) -> Result<cortexkit_role_llm_runner_conformance::UserCommandObservation, HarnessError> {
        let root = self.root_for(session)?;
        let record = super::native::session(&root, session)?;
        let key = record["key"]
            .as_str()
            .ok_or_else(|| error("session has no native host key"))?;
        let host_commands = host_commands(&root.join("crash/runner-host-commands.jsonl"), key)?;
        let captured = self.observe(session, Vec::new())?;
        if captured.model_inputs.is_empty() {
            return Err(error(
                "user-command observation has no captured canonical model input",
            ));
        }
        Ok(
            cortexkit_role_llm_runner_conformance::UserCommandObservation {
                provider_calls,
                model_inputs: captured
                    .model_inputs
                    .into_iter()
                    .map(|input| json!(input))
                    .collect(),
                host_commands,
            },
        )
    }

    pub fn launched(&mut self, root: &Path) {
        self.instances.push(root.to_path_buf());
    }

    pub fn routed(&mut self, session: &str, root: &Path) -> Result<(), HarnessError> {
        let instance = self
            .instances
            .iter()
            .rposition(|known| known == root)
            .ok_or_else(|| error("session routed to an unknown instance"))?;
        self.sessions.insert(session.to_owned(), instance);
        Ok(())
    }

    pub fn observe(
        &self,
        session: &str,
        calls: Vec<CompactionCall>,
    ) -> Result<CompactionObservation, HarnessError> {
        let instance = self
            .sessions
            .get(session)
            .ok_or_else(|| error("no instance routed for this session"))?;
        // A restart case can launch another instance while the main suite stays live.
        // Both the capture path and session reference must use the routed instance.
        let root = self
            .instances
            .get(*instance)
            .ok_or_else(|| error("instance missing"))?;
        let project = std::fs::canonicalize(root.join("project")).map_err(error)?;
        let session_ref = cortexkit_role_llm_runner::session_ref(
            "opencode",
            project
                .to_str()
                .ok_or_else(|| error("project root is not UTF-8"))?,
            session,
        );
        let record = match std::fs::read_to_string(root.join("crash/runner-model-inputs.jsonl")) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(error(e)),
        };
        let mut model_inputs = Vec::new();
        for line in record.lines() {
            let value: Value = serde_json::from_str(line).map_err(error)?;
            if value["session_ref"] == session_ref.as_str() {
                model_inputs.push(serde_json::from_value(value["entries"].clone()).map_err(error)?);
            }
        }
        let observation = CompactionObservation {
            // The module-launched private OpenCode host runs no standalone Magic
            // Context, so no session can ever be handed to one.
            standalone_handoffs: 0,
            calls,
            model_inputs,
            // This fixture has no bus observer or view-publishing hook. Cases
            // that need cut notices remain inapplicable until those are supplied.
            notices: Vec::new(),
        };
        // Keep the two counts separately: the kit reports the same failure for an
        // incorrect Setup count and an incorrect model-input count.
        writeln!(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(root.join("compaction-observations.jsonl"))
                .map_err(error)?,
            "{}",
            json!({
                "session": session,
                "session_ref": session_ref.as_str(),
                "setup_calls": observation.calls.len(),
                "setup_request_ids": observation.calls.iter().map(|call| &call.request_id).collect::<Vec<_>>(),
                "model_inputs": observation.model_inputs.len(),
            })
        )
        .map_err(error)?;
        Ok(observation)
    }
}

fn host_commands(path: &Path, key: &str) -> Result<Vec<String>, HarnessError> {
    let record = std::fs::read_to_string(path).map_err(error)?;
    let mut latest = None;
    for line in record.lines() {
        let entry: Value = serde_json::from_str(line).map_err(error)?;
        if entry["key"] == key {
            latest = Some(entry);
        }
    }
    let latest =
        latest.ok_or_else(|| error("host command-list observation missing for this session"))?;
    if let Some(reason) = latest["error"].as_str() {
        return Err(error(format!(
            "host command-list observation failed: {reason}"
        )));
    }
    let names: Vec<String> = serde_json::from_value(latest["commands"].clone()).map_err(error)?;
    Ok(names
        .into_iter()
        .filter(|name| {
            matches!(name.as_str(), "ctx-status" | "ctx-wrapup")
                || ["conformance-tools-", "conformance-compaction-"]
                    .iter()
                    .any(|prefix| name.starts_with(prefix))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_llm_runner::read::{EntrySource, ModelEntry};

    #[test]
    fn host_command_observation_never_substitutes_an_empty_menu() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("menus.jsonl");
        assert!(host_commands(&path, "session-key").is_err());
        std::fs::write(&path,format!("{}\n{}\n",json!({"key":"other","commands":[]}),json!({"key":"session-key","commands":["init","ctx-status","conformance-tools-ctx-wrapup"]}))).unwrap();
        assert_eq!(
            host_commands(&path, "session-key").unwrap(),
            ["ctx-status", "conformance-tools-ctx-wrapup"]
        );
        assert!(host_commands(&path, "missing").is_err());
        std::fs::write(
            &path,
            json!({"key":"session-key","error":"endpoint failed"}).to_string(),
        )
        .unwrap();
        assert!(host_commands(&path, "session-key")
            .unwrap_err()
            .to_string()
            .contains("endpoint failed"));
        std::fs::write(
            &path,
            json!({"key":"session-key","commands":[]}).to_string(),
        )
        .unwrap();
        assert!(host_commands(&path, "session-key").unwrap().is_empty());
    }

    fn instance(root: &Path, session: &str, text: &str) -> String {
        std::fs::create_dir_all(root.join("project")).unwrap();
        std::fs::create_dir_all(root.join("crash")).unwrap();
        let project = std::fs::canonicalize(root.join("project")).unwrap();
        let session_ref =
            cortexkit_role_llm_runner::session_ref("opencode", project.to_str().unwrap(), session);
        let entry = ModelEntry::new(
            EntrySource::Message {
                ordinal: 0,
                mid: "prompt-1".into(),
            },
            json!({"info":{"id":"prompt-1","role":"user"},"parts":[{"type":"text","text":text}]}),
        );
        std::fs::write(
            root.join("crash/runner-model-inputs.jsonl"),
            format!(
                "{}\n",
                json!({"session_ref":session_ref.as_str(),"entries":[entry]})
            ),
        )
        .unwrap();
        session_ref.as_str().into()
    }

    #[test]
    fn observing_a_session_uses_its_routed_instance_after_another_launch() {
        let temp = tempfile::tempdir().unwrap();
        let main = temp.path().join("main");
        let restart = temp.path().join("send-status-restart");
        let main_ref = instance(&main, "refusals", "retry-after-refusal");
        let restart_ref = instance(&restart, "follow", "held-steer");
        let mut captures = Captures::default();
        captures.launched(&main);
        captures.routed("refusals", &main).unwrap();
        captures.launched(&restart);
        captures.routed("follow", &restart).unwrap();
        // These synthetic capture roots model the suite keeping its main instance
        // while restart cases use separate instances; no daemons run in this test.
        captures.routed("refusals", &main).unwrap();
        let calls = ["failed-setup", "ready-setup"]
            .into_iter()
            .map(|id| CompactionCall {
                request_id: id.into(),
                lineage_id: None,
                setup_identity: cortexkit_role_llm_runner_conformance::CompactionSetupIdentity {
                    harness: "opencode".into(),
                    session: "refusals".into(),
                },
                route_identity: cortexkit_role_llm_runner_conformance::CompactionRouteIdentity {
                    harness: "runner".into(),
                    session: String::new(),
                    project_root: main.join("project").display().to_string(),
                },
            })
            .collect();
        let observation = captures.observe("refusals", calls).unwrap();
        assert_eq!(observation.calls.len(), 2);
        assert_eq!(
            observation.model_inputs.len(),
            1,
            "capture lookup lost the main instance's model input after another instance launched"
        );
        assert_eq!(
            observation.model_inputs[0][0].message["parts"][0]["text"],
            "retry-after-refusal"
        );
        let diagnostic: Value = serde_json::from_str(
            &std::fs::read_to_string(main.join("compaction-observations.jsonl")).unwrap(),
        )
        .unwrap();
        assert_eq!(diagnostic["session_ref"], main_ref);
        assert_eq!(diagnostic["setup_calls"], 2);
        assert_eq!(
            diagnostic["setup_request_ids"],
            json!(["failed-setup", "ready-setup"])
        );
        assert_eq!(diagnostic["model_inputs"], 1);
        assert!(!restart.join("compaction-observations.jsonl").exists());
        let other = captures.observe("follow", Vec::new()).unwrap();
        assert_eq!(other.model_inputs.len(), 1);
        assert_eq!(
            other.model_inputs[0][0].message["parts"][0]["text"],
            "held-steer"
        );
        let diagnostic: Value = serde_json::from_str(
            &std::fs::read_to_string(restart.join("compaction-observations.jsonl")).unwrap(),
        )
        .unwrap();
        assert_eq!(diagnostic["session_ref"], restart_ref);
        assert!(captures.observe("unrouted", Vec::new()).is_err());
    }
}
