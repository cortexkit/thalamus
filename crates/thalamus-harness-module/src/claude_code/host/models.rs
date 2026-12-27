//! Which models Claude Code runs, and their limits.

use super::{ClaudeCodeHost, PROVIDER};
use crate::runner::host::ModelLogin;

/// The context window and output limit, in tokens, of each Claude 5 or later model Claude
/// Code 2.1.318 runs, as that release itself gives them: the window is what its
/// `get_context_usage` control request reports as `maxTokens` for the model, and the output
/// limit is the `max_tokens` it puts on the model's requests (its request journal records
/// it). The models are the Claude 5 and later ids the 2.1.318 binary names. The real test
/// `real_claude_code_reports_the_model_limits_the_host_lists` holds the table to the
/// pinned release, so moving the pin fails it until the table is read again. A model the
/// table doesn't list has no limits ([`crate::runner::host::Host::model_limits`]): its
/// session's compaction is refused, never sized by a guess.
pub const MODEL_LIMITS: &[(&str, u64, u64)] = &[
    ("claude-fable-5", 1_000_000, 64_000),
    ("claude-fable-5-1", 1_000_000, 64_000),
    ("claude-fable-5-2", 1_000_000, 128_000),
    ("claude-haiku-5-5", 1_000_000, 128_000),
    ("claude-mythos-5", 1_000_000, 64_000),
    ("claude-mythos-5-1", 1_000_000, 64_000),
    ("claude-mythos-5-2", 1_000_000, 128_000),
    ("claude-opus-5", 1_000_000, 64_000),
    ("claude-opus-5-5", 1_000_000, 128_000),
    ("claude-opus-5-6", 1_000_000, 128_000),
    ("claude-sonnet-5", 1_000_000, 64_000),
    ("claude-sonnet-5-5", 1_000_000, 128_000),
    ("claude-sonnet-5-6", 1_000_000, 128_000),
];

/// `model`'s window and output limit ([`MODEL_LIMITS`]), when the table lists it.
pub(crate) fn model_limits(model: &crate::management::OpenModel) -> Option<(u64, u64)> {
    (model.provider == PROVIDER)
        .then(|| limits_of(&model.id))
        .flatten()
}

pub(super) fn limits_of(id: &str) -> Option<(u64, u64)> {
    MODEL_LIMITS
        .iter()
        .find(|(listed, _, _)| *listed == id)
        .map(|(_, window, output)| (*window, *output))
}

/// Whether `id` names an Anthropic model by its full id (`claude-opus-4-5`), not by one
/// of Claude Code's aliases (`sonnet`, `opus[1m]`, `best`): Claude Code resolves an alias
/// to an id of its own choosing, which the gateway couldn't check a request against.
pub(super) fn full_model_id(id: &str) -> bool {
    id.strip_prefix("claude-").is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.')
    })
}

impl ClaudeCodeHost {
    /// Whether Claude Code runs the models of `provider`: Anthropic's own, and those that a
    /// company gateway serves over Anthropic's API. `None` while the vault hasn't said yet
    /// which gateways there are.
    pub(super) fn takes_provider(&self, provider: &str) -> Option<bool> {
        if provider == PROVIDER {
            return Some(true);
        }
        let Some(runner) = self.runner() else {
            return Some(false);
        };
        let gateways = &runner.serves.1;
        gateways
            .known()
            .then(|| gateways.served(provider) == PROVIDER)
    }

    /// The vault that the gateway reads its accounts from.
    pub(crate) fn set_logins(&self, logins: crate::listed_logins::ListedLogins) {
        let _ = self.logins.set(logins);
    }

    /// Why no turn could run on a model of `provider`: the gateway would find neither a Claude
    /// subscription nor, for another provider, a company gateway of that name in the vault. A
    /// provider that people sign in to elsewhere is no gateway, and no sign-in would help.
    pub(super) async fn sign_in(&self, provider: &str) -> ModelLogin {
        use crate::runner::serves::{is_gateway, is_vendor};

        let Some(logins) = self.logins.get() else {
            return ModelLogin::Unverified;
        };
        if provider == PROVIDER {
            logins
                .check(|row| {
                    #[cfg(feature = "test-support")]
                    if super::gateway::stand_in::is_fixture_key(row) {
                        return true;
                    }
                    super::gateway::takes_subscription(row)
                })
                .await
        } else if !is_vendor(provider) {
            logins
                .check(|row| is_gateway(row) && row.provider_ids.iter().any(|id| id == provider))
                .await
        } else {
            ModelLogin::Available
        }
    }
}

#[cfg(test)]
mod tests;
