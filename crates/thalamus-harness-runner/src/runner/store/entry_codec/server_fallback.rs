use super::ServerFallbackFacts;
use cortexkit_role_llm_runner::{display::host_codes, read::HostPart};
use serde_json::json;

impl ServerFallbackFacts {
    /// The codec supplies only the documented signature fields of reasoning parts,
    /// keyed by their position in the stored content array.
    pub(super) fn from_signatures<'a>(
        signatures: impl Iterator<Item = (usize, &'a str)>,
        provider: Option<&str>,
    ) -> Self {
        let mut facts = Self::default();
        let mut boundaries = None;
        for (index, signature) in signatures {
            if let Some(suffix) = signature.strip_prefix(host_codes::SERVER_FALLBACK_PREFIX) {
                // A second boundary is ambiguous even if it is identical or malformed.
                boundaries = Some(if boundaries.is_none() {
                    models(suffix)
                } else {
                    None
                });
            } else if !signature.starts_with(host_codes::SERVER_FALLBACK_USAGE_PREFIX) {
                continue;
            }
            facts
                .host_parts
                .push(HostPart::new(index.to_string()).with_host_code(host_codes::SERVER_FALLBACK));
        }
        if let Some((requested, answered)) = boundaries.flatten() {
            let qualify = |id| match provider.filter(|provider| !provider.is_empty()) {
                Some(provider) => format!("{provider}/{id}"),
                None => String::from(id),
            };
            // Decode as the shared ModelFallback so its validation applies to the wire fact.
            facts.model_fallback = serde_json::from_value(json!({
                "requested": qualify(requested),
                "answered": qualify(answered),
            }))
            .ok();
        }
        facts
    }
}

fn models(suffix: &str) -> Option<(&str, &str)> {
    fn is_claude_id(id: &str) -> bool {
        let Some((prefix, name)) = id.split_at_checked("claude-".len()) else {
            return false;
        };
        id.len() <= 128
            && prefix.eq_ignore_ascii_case("claude-")
            && !name.is_empty()
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }

    let (requested, answered) = suffix.split_once('|')?;
    (requested != answered && is_claude_id(requested) && is_claude_id(answered))
        .then_some((requested, answered))
}

#[cfg(test)]
mod tests;
