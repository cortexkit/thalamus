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
        let (action, harness) = match self.op {
            WireOp::Status => return Ok(None),
            WireOp::Install => (
                "Install a private Thalamus copy of",
                decode_mutation(self.params())?,
            ),
            WireOp::Remove => (
                "Remove private Thalamus copies of",
                reader.check_remove(self.params())?,
            ),
        };
        let name = match harness {
            DiscoverableHarness::ClaudeCode => "Claude Code",
            DiscoverableHarness::Antigravity => "Antigravity",
        };
        Ok(Some(format!("{action} {name}")))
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
