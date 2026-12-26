use serde::Deserialize;
use serde_json::{value::RawValue, Value};

use super::{decode_mutation, DiscoverableHarness, StatusReader};
use crate::{
    harness_versions::Harness,
    runner::{Refusal, Runner},
};

pub(crate) const STATUS: &str = "harness.status";
pub(crate) const INSTALL: &str = "harness.install";
pub(crate) const REMOVE: &str = "harness.remove";
pub(crate) const CHOOSE_FOLDER: &str = "agent_streams.choose_folder";

pub(crate) enum WireOp {
    Status,
    Install,
    Remove,
    ChooseFolder,
}

impl WireOp {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Status => STATUS,
            Self::Install => INSTALL,
            Self::Remove => REMOVE,
            Self::ChooseFolder => CHOOSE_FOLDER,
        }
    }
}

pub(crate) struct WireRequest {
    pub(crate) op: WireOp,
    params: Option<Box<RawValue>>,
}

impl WireRequest {
    pub(crate) fn parse(body: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Envelope<'a> {
            #[serde(borrow)]
            method: std::borrow::Cow<'a, str>,
            params: Option<&'a RawValue>,
        }

        let Envelope { method, params } = serde_json::from_slice(body).ok()?;
        let op = match method.as_ref() {
            STATUS => WireOp::Status,
            INSTALL => WireOp::Install,
            REMOVE => WireOp::Remove,
            CHOOSE_FOLDER => WireOp::ChooseFolder,
            _ => return None,
        };
        Some(Self {
            op,
            params: params.map(ToOwned::to_owned),
        })
    }

    fn params(&self) -> &[u8] {
        self.params
            .as_deref()
            .map_or(b"null", |p| p.get().as_bytes())
    }

    pub(crate) fn needs_runner(&self) -> bool {
        matches!(self.op, WireOp::ChooseFolder)
    }

    pub(crate) fn confirmation(
        &self,
        reader: Option<&StatusReader>,
    ) -> Result<Option<String>, Refusal> {
        let name = |harness: DiscoverableHarness| Harness::from(harness).name();
        // A person reads this in the question whether it's them.
        Ok(Some(match self.op {
            WireOp::Status | WireOp::ChooseFolder => return Ok(None),
            WireOp::Install => format!(
                "Install {} for CortexKit",
                name(decode_mutation(self.params())?)
            ),
            WireOp::Remove => format!(
                "Remove CortexKit's copy of {}",
                name(management(reader)?.check_remove(self.params())?)
            ),
        }))
    }

    pub(crate) async fn serve(
        &self,
        reader: Option<&StatusReader>,
        runner: Option<&Runner>,
    ) -> Result<serde_json::Result<Value>, Refusal> {
        match self.op {
            WireOp::Status => management(reader)?
                .status(self.params())
                .await
                .map(serde_json::to_value),
            WireOp::Install => management(reader)?
                .install(self.params())
                .await
                .map(serde_json::to_value),
            WireOp::Remove => management(reader)?
                .remove(self.params())
                .await
                .map(serde_json::to_value),
            WireOp::ChooseFolder => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Choice {
                    session_ref: String,
                    folder: String,
                }
                let choice: Choice = serde_json::from_slice(self.params())
                    .map_err(|why| Refusal::new("invalid_request", &why.to_string(), None))?;
                let runner = runner.ok_or_else(|| {
                    Refusal::new("unavailable", "the runner is not available", None)
                })?;
                runner
                    .choose_return_folder(&choice.session_ref, std::path::Path::new(&choice.folder))
                    .await?;
                Ok(Ok(serde_json::json!({"result": {"state": "restoring"}})))
            }
        }
    }
}

fn management(reader: Option<&StatusReader>) -> Result<&StatusReader, Refusal> {
    reader.ok_or_else(|| {
        Refusal::new(
            "unavailable",
            "harness management has no module data directory",
            None,
        )
    })
}

#[cfg(test)]
#[test]
fn the_question_names_cortexkit_and_the_program() {
    let root = tempfile::tempdir().unwrap();
    let reader = StatusReader::stored(root.path().to_owned());
    for (method, harness, summary) in [
        (INSTALL, "claude-code", "Install Claude Code for CortexKit"),
        (INSTALL, "antigravity", "Install Antigravity for CortexKit"),
        (INSTALL, "opencode", "Install OpenCode for CortexKit"),
        (
            REMOVE,
            "claude-code",
            "Remove CortexKit's copy of Claude Code",
        ),
        (
            REMOVE,
            "antigravity",
            "Remove CortexKit's copy of Antigravity",
        ),
        (REMOVE, "opencode", "Remove CortexKit's copy of OpenCode"),
    ] {
        let body = serde_json::json!({"method": method, "params": {"harness": harness}});
        let request = WireRequest::parse(body.to_string().as_bytes()).unwrap();
        let question = request.confirmation(Some(&reader)).ok().flatten();
        assert_eq!(question.as_deref(), Some(summary));
    }
}
