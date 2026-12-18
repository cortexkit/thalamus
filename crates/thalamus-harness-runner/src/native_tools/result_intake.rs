//! Intake of model-facing provider answers. Control replies and already recorded
//! outcomes do not pass through this boundary.

use super::{bounded, Outcome, Route};
use cortexkit_role_llm_runner::tool_result_limit::{self as limit, ResultCut};
use cortexkit_role_tool_provider::result::{self, ResultFormat, ToolResult};
use serde_json::{json, Value};

pub(crate) const CUT_TOOL_RESULTS: bool = false;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    #[default]
    Legacy,
    V1,
}

impl Format {
    pub(crate) fn at_dispatch(route: &dyn Route, catalog: Option<&ResultFormat>) -> Self {
        Self::negotiated(route.declares_tool_result_v1(), catalog)
    }

    fn negotiated(bind: bool, catalog: Option<&ResultFormat>) -> Self {
        if bind && catalog == Some(&ResultFormat::ToolResultV1) {
            Self::V1
        } else {
            Self::Legacy
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::V1 => "tool-result/v1",
        }
    }

    pub(crate) fn from_stored(value: Option<&str>) -> Self {
        if value == Some("tool-result/v1") {
            Self::V1
        } else {
            Self::Legacy
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Policy {
    pub(crate) cut: bool,
    pub(crate) format: Format,
}

impl Policy {
    pub(crate) fn current(format: Format) -> Self {
        Self {
            cut: CUT_TOOL_RESULTS,
            format,
        }
    }

    pub(crate) fn validate(self, body: &Value) -> Result<Option<ToolResult>, Outcome> {
        if !self.content_only() {
            return Ok(None);
        }
        let invalid = || {
            Outcome::unknown(
                "invalid_provider_reply",
                json!({"cause":"undecodable_reply"}),
            )
        };
        // Validate the provider's body, not the result after adding the runner's note.
        let decoded = serde_json::from_value(body.clone()).map_err(|_| invalid())?;
        result::validate(&decoded).map_err(|_| invalid())?;
        // The typed validator cannot see unknown members, which still count for transport.
        if serde_json::to_vec(body)
            .expect("a JSON value serializes")
            .len()
            >= result::MAX_RESULT_BYTES
        {
            return Err(invalid());
        }
        Ok(Some(decoded))
    }

    pub(crate) fn content_only(self) -> bool {
        self.cut && self.format == Format::V1
    }

    pub(crate) fn payload(self, body: Value) -> Intake {
        match self.validate(&body) {
            Ok(decoded) => self.validated(body, decoded),
            Err(outcome) => outcome.into(),
        }
    }

    pub(crate) fn validated(self, mut result: Value, decoded: Option<ToolResult>) -> Intake {
        if !self.cut {
            return bounded(Outcome::Completed { result }).into();
        }
        let cut = if let Some(mut typed) = decoded {
            let cut = limit::cut(&mut typed);
            if cut.is_some() {
                result["content"] = json!(typed.content);
            }
            // Host adapters give the legacy output string priority over content. A
            // negotiated reply uses content, even if an unknown member was named output.
            if result["output"].is_string() {
                result
                    .as_object_mut()
                    .expect("decoded tool result")
                    .remove("output");
            }
            cut
        } else if let Some((shortened, cut)) = limit::cut_legacy(&result) {
            let mut shortened = json!(shortened);
            if let (Some(original), Some(shortened_object)) =
                (result.as_object(), shortened.as_object_mut())
            {
                // The legacy cutter returns the model-facing content without the rest of
                // the provider's envelope. Restore members it did not change, but keep its
                // shortened value for every member it returned.
                for (key, value) in original {
                    shortened_object
                        .entry(key.clone())
                        .or_insert_with(|| value.clone());
                }
            }
            result = shortened;
            Some(cut)
        } else {
            None
        };
        Intake {
            outcome: Outcome::Completed { result },
            cut,
        }
    }

    pub(crate) fn failure(self, mut outcome: Outcome, provider_refusal: bool) -> Intake {
        if !self.cut {
            return bounded(outcome).into();
        }
        let cut = match &mut outcome {
            Outcome::ProviderError { message, .. } if provider_refusal => {
                limit::cut_refusal(message)
            }
            _ => None,
        };
        Intake { outcome, cut }
    }
}

pub struct Intake {
    pub(crate) outcome: Outcome,
    pub(crate) cut: Option<ResultCut>,
}

impl From<Outcome> for Intake {
    fn from(outcome: Outcome) -> Self {
        Self { outcome, cut: None }
    }
}

/// A terminal provider report, with the payload distinguished from any status
/// text the runner supplied in its place.
pub enum TerminalReply {
    Payload(Value),
    Status(Outcome),
}

impl TerminalReply {
    pub(crate) fn into_outcome(self) -> Outcome {
        match self {
            Self::Payload(result) => Outcome::Completed { result },
            Self::Status(outcome) => outcome,
        }
    }

    pub(crate) fn intake(self, policy: Policy) -> Intake {
        match self {
            Self::Payload(result) => policy.payload(result),
            Self::Status(outcome) if !policy.cut => bounded(outcome).into(),
            Self::Status(outcome) => outcome.into(),
        }
    }
}

#[cfg(test)]
mod tests;
