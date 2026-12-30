//! Which conformance instance each session was routed to, and the user-command
//! observations read from it.
use cortexkit_role_harness::HarnessError;
use serde_json::Value;
use std::{
    collections::BTreeMap,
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
    pub(super) fn main_root(&self) -> Result<PathBuf, HarnessError> {
        self.instances
            .iter()
            .rev()
            .find(|path| path.file_name().is_some_and(|name| name == "main"))
            .cloned()
            .ok_or_else(|| error("no launched main suite instance"))
    }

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
        model_inputs: Vec<Value>,
        host_commands: Vec<String>,
    ) -> Result<cortexkit_role_llm_runner_conformance::UserCommandObservation, HarnessError> {
        self.root_for(session)?;
        if model_inputs.is_empty() {
            return Err(error(
                "user-command observation has no captured model request",
            ));
        }
        Ok(
            cortexkit_role_llm_runner_conformance::UserCommandObservation {
                provider_calls,
                model_inputs,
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
}
