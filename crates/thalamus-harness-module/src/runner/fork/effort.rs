//! Cache-preserving fork effort changes. Entries require recorded host-specific evidence.
use super::*;

#[derive(Clone, Copy, Debug)]
pub(crate) struct RecordedModel {
    pub host: &'static str,
    pub provider: &'static str,
    pub model: &'static str,
    pub requires_adaptive: bool,
}

// The models whose effort a fork may lower on each host. Anthropic documents that a
// per-message effort change leaves everything before it unchanged, so the cached prefix
// still matches, while a top-level change can invalidate the cache
// (platform.claude.com/docs/en/build-with-claude/effort-per-message, "Per-message or
// top-level effort"). These four are also the models whose effort is changed mid-session
// in daily use, with the cache holding. The same page refuses a changed per-message effort
// on Sonnet 5.5 under `between_tools` thinking (and on Haiku 5.5 with thinking off), so
// Opus and Sonnet 5.5 lower only under adaptive thinking. Add a model only with that
// evidence: never from its name, or from its accepting an effort setting.
pub(crate) const RECORDED_MODELS: &[RecordedModel] = &recorded_models();

const fn recorded_models() -> [RecordedModel; 12] {
    const fn on(host: &'static str, model: &'static str, requires_adaptive: bool) -> RecordedModel {
        RecordedModel {
            host,
            provider: "anthropic",
            model,
            requires_adaptive,
        }
    }
    let mut models = [on("", "", false); 12];
    let hosts = [
        crate::opencode2::HARNESS,
        crate::pi_head::HARNESS,
        crate::claude_code::HARNESS,
    ];
    let mut at = 0;
    while at < hosts.len() {
        models[at * 4] = on(hosts[at], "claude-fable-5-1", false);
        models[at * 4 + 1] = on(hosts[at], "claude-fable-5-2", false);
        models[at * 4 + 2] = on(hosts[at], "claude-opus-5-5", true);
        models[at * 4 + 3] = on(hosts[at], "claude-sonnet-5-5", true);
        at += 1;
    }
    models
}

/// A hint handed to a host that owns the frozen request. The host checks adaptive
/// thinking when required and computes the lower effort from that request, not live state.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Hint {
    pub effort: ForkEffort,
    pub requires_adaptive: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Change {
    pub effort: ForkEffort,
    pub previous: String,
    pub model: Value,
}

impl Change {
    pub(super) fn marker(&self) -> Value {
        json!({"effort": self.effort, "previous": self.previous})
    }
}

pub(crate) fn declared(host: &str) -> bool {
    RECORDED_MODELS.iter().any(|entry| entry.host == host)
}

pub(super) fn decode(params: &Value, declared: bool) -> Result<ForkAskRequest, Refusal> {
    let allowed = if declared {
        &["fork_id", "ask_id", "question", "effort"][..]
    } else {
        &["fork_id", "ask_id", "question"][..]
    };
    // Validate the optional value separately so every invalid type, including a string
    // outside the closed vocabulary, names effort rather than the whole params object.
    if let Some(value) = params.get("effort") {
        if !declared || level(value).is_none() {
            return Err(Refusal::invalid("effort"));
        }
    }
    strict(params, allowed)
}

impl Runner {
    pub(super) fn fork_effort_declared(&self, host: &str) -> bool {
        self.fork_host(host)
            .is_some_and(|host_impl| !host_impl.forks().effort_models(host).is_empty())
    }

    pub(super) fn fork_effort_hint(
        &self,
        host: &str,
        model: &Value,
        effort: Option<ForkEffort>,
    ) -> Option<Hint> {
        let effort = effort?;
        let entry = self
            .fork_host(host)?
            .forks()
            .effort_models(host)
            .into_iter()
            .find(|entry| model["providerID"] == entry.provider && model["id"] == entry.model)?;
        Some(Hint {
            effort,
            requires_adaptive: entry.requires_adaptive,
        })
    }

    pub(crate) fn describe_fork_effort(&self, host: &str, mut description: Value) -> Value {
        if self.fork_effort_declared(host) {
            let capabilities = description["capabilities"]
                .as_array_mut()
                .expect("capabilities are an array");
            if !capabilities
                .iter()
                .any(|value| value == groups::FORK_EFFORT)
            {
                capabilities.push(json!(groups::FORK_EFFORT));
            }
        }
        description
    }
}

/// An extension or gateway may report a changed effort only for an admitted hint,
/// and never above it. An absent/invalid confirmation preserves the old answer bytes.
pub(super) fn confirmed(
    hint: Option<ForkEffort>,
    applied: Option<ForkEffort>,
) -> Option<ForkEffort> {
    applied.filter(|applied| hint.is_some_and(|hint| *applied <= hint))
}

pub(super) fn level(value: &Value) -> Option<ForkEffort> {
    serde_json::from_value(value.clone()).ok()
}

pub(super) fn lower(hint: ForkEffort, previous: &str) -> Option<ForkEffort> {
    let previous = ["low", "medium", "high", "xhigh", "max"]
        .iter()
        .position(|level| *level == previous)?;
    let hint_rank = match hint {
        ForkEffort::Low => 0,
        ForkEffort::Medium => 1,
        ForkEffort::High => 2,
        _ => return None,
    };
    (hint_rank < previous).then_some(hint)
}

#[cfg(test)]
mod tests;
