use serde::Deserialize;
use serde_json::{value::RawValue, Value};

use super::{decode_mutation, DiscoverableHarness, StatusReader};
use crate::runner::Refusal;

pub(crate) const STATUS: &str = "harness.status";
pub(crate) const INSTALL: &str = "harness.install";
pub(crate) const REMOVE: &str = "harness.remove";

pub(crate) enum WireOp {
    Status,
    Install,
    Remove,
}

impl WireOp {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Status => STATUS,
            Self::Install => INSTALL,
            Self::Remove => REMOVE,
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

    pub(crate) fn confirmation(&self, reader: &StatusReader) -> Result<Option<String>, Refusal> {
        let name = |harness| match harness {
            DiscoverableHarness::ClaudeCode => "Claude Code",
            DiscoverableHarness::Antigravity => "Antigravity",
            DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => "OpenCode",
            DiscoverableHarness::Pi => "Pi",
        };
        // A person reads this in the question whether it's them.
        Ok(Some(match self.op {
            WireOp::Status => return Ok(None),
            WireOp::Install => format!(
                "Install {} for CortexKit",
                name(decode_mutation(self.params())?)
            ),
            WireOp::Remove => format!(
                "Remove CortexKit's copy of {}",
                name(reader.check_remove(self.params())?)
            ),
        }))
    }

    pub(crate) async fn serve(
        &self,
        reader: &StatusReader,
    ) -> Result<serde_json::Result<Value>, Refusal> {
        match self.op {
            WireOp::Status => reader.status(self.params()).await.map(serde_json::to_value),
            WireOp::Install => reader
                .install(self.params())
                .await
                .map(serde_json::to_value),
            WireOp::Remove => reader.remove(self.params()).await.map(serde_json::to_value),
        }
    }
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
        let question = request.confirmation(&reader).ok().flatten();
        assert_eq!(question.as_deref(), Some(summary));
    }
}
