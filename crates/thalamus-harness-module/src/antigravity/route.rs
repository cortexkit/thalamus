//! Cloud Code route IDs for the Antigravity login's Model Catalog rows.

use std::fmt;

struct Routes {
    default: &'static str,
    low: &'static str,
    medium: &'static str,
    high: &'static str,
    xhigh: Option<&'static str>,
    /// The model's context window and output limit, from the Model Catalog's row.
    limits: (u64, u64),
    /// The oldest agent release Google serves the model to, when newer than every
    /// release this host accepts. Google offers new Gemini models only to new releases.
    since: Option<&'static str>,
}

// The route strings come from antigravity-auth's AGY_NATIVE_MODEL_DEFINITIONS;
// the default for each row follows resolveModelWithTier and the tier helpers.
const ROUTES: &[(&str, Routes)] = &[
    (
        "google/antigravity-claude-opus-5-5",
        Routes {
            default: "claude-opus-5-5-low",
            low: "claude-opus-5-5-low",
            medium: "claude-opus-5-5-medium",
            high: "claude-opus-5-5-high",
            xhigh: None,
            limits: (1_000_000, 128_000),
            since: None,
        },
    ),
    (
        "google/antigravity-claude-sonnet-5-5",
        Routes {
            default: "claude-sonnet-5-5-low",
            low: "claude-sonnet-5-5-low",
            medium: "claude-sonnet-5-5-medium",
            high: "claude-sonnet-5-5-high",
            xhigh: None,
            limits: (1_000_000, 128_000),
            since: None,
        },
    ),
    (
        "google/antigravity-gemini-4-carbon",
        Routes {
            default: "gemini-4-carbon-medium",
            low: "gemini-4-carbon-low",
            medium: "gemini-4-carbon-medium",
            high: "gemini-4-carbon-high",
            xhigh: None,
            limits: (1_048_576, 65_536),
            since: None,
        },
    ),
    (
        "google/antigravity-gemini-4-hydrogen",
        Routes {
            default: "gemini-4-hydrogen-high",
            low: "gemini-4-hydrogen-low",
            medium: "gemini-4-hydrogen-medium",
            high: "gemini-4-hydrogen-high",
            xhigh: Some("gemini-4-hydrogen-xhigh"),
            limits: (1_048_576, 65_536),
            since: None,
        },
    ),
    (
        "google/antigravity-gemini-helium",
        Routes {
            default: "gemini-helium-high",
            low: "gemini-helium-low",
            medium: "gemini-helium-medium",
            high: "gemini-helium-high",
            xhigh: Some("gemini-helium-xhigh"),
            limits: (524_288, 65_536),
            since: Some("1.6.1"),
        },
    ),
    (
        "google/antigravity-gemini-4-neon",
        Routes {
            default: "gemini-4-neon-high",
            low: "gemini-4-neon-low",
            medium: "gemini-4-neon-medium",
            high: "gemini-4-neon-high",
            xhigh: Some("gemini-4-neon-xhigh"),
            limits: (524_288, 65_536),
            since: None,
        },
    ),
];

/// The context window and output limit of the Model Catalog row `provider/model`, when
/// it is one this host routes.
pub(super) fn limits(provider: &str, model: &str) -> Option<(u64, u64)> {
    let row = format!("{provider}/{model}");
    ROUTES
        .iter()
        .find(|(name, _)| *name == row)
        .map(|(_, routes)| routes.limits)
}

/// The models this host serves on agent release `version`, by provider: what the
/// runner lists for routing.
pub(crate) fn served(
    version: &str,
) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
    let mut served =
        std::collections::BTreeMap::<String, std::collections::BTreeSet<String>>::new();
    for (row, _) in ROUTES
        .iter()
        .filter(|(_, routes)| routes.since.is_none_or(|since| at_least(version, since)))
    {
        let (provider, model) = row.split_once('/').expect("route rows are provider/model");
        served
            .entry(provider.into())
            .or_default()
            .insert(model.into());
    }
    served
}

/// Whether release `version` is `since` or newer, comparing dotted numbers.
fn at_least(version: &str, since: &str) -> bool {
    let numbers = |release: &str| -> Vec<u64> {
        release
            .split('.')
            .map(|part| part.parse().unwrap_or(0))
            .collect()
    };
    numbers(version) >= numbers(since)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum RouteError {
    RetiredModel(String),
    UnknownModelEffort {
        model_id: String,
        effort: Option<String>,
    },
}

impl fmt::Display for RouteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RetiredModel(model_id) => write!(f, "retired Antigravity model {model_id:?}"),
            Self::UnknownModelEffort { model_id, effort } => {
                write!(
                    f,
                    "unknown Antigravity model/effort: {model_id:?}, {effort:?}"
                )
            }
        }
    }
}

impl std::error::Error for RouteError {}

pub(super) fn resolve_native_route_id(
    model_id: &str,
    effort: Option<&str>,
) -> Result<&'static str, RouteError> {
    let route =
        ROUTES
            .iter()
            .find(|(id, _)| *id == model_id)
            .and_then(|(_, routes)| match effort {
                None => Some(routes.default),
                Some("low") => Some(routes.low),
                Some("medium") => Some(routes.medium),
                Some("high") => Some(routes.high),
                Some("xhigh") => routes.xhigh,
                _ => None,
            });
    route.ok_or_else(|| {
        if is_retired(model_id) {
            RouteError::RetiredModel(model_id.to_owned())
        } else {
            RouteError::UnknownModelEffort {
                model_id: model_id.to_owned(),
                effort: effort.map(str::to_owned),
            }
        }
    })
}

/// The model name the agent addresses for a run on `route_id`. The agent takes the
/// route the gateway lists, files it under its own model and thinking level, and then
/// calls the bare family ("gemini-4-neon" for "gemini-4-neon-high"), with the level in
/// its request. A route outside the table is addressed as itself.
pub(super) fn agent_model(route_id: &str) -> &str {
    let table_route = ROUTES.iter().any(|(_, routes)| {
        [routes.low, routes.medium, routes.high]
            .into_iter()
            .chain(routes.xhigh)
            .any(|route| route == route_id)
    });
    if !table_route {
        return route_id;
    }
    ["-xhigh", "-medium", "-high", "-low"]
        .into_iter()
        .find_map(|effort| route_id.strip_suffix(effort))
        .unwrap_or(route_id)
}

fn is_retired(model_id: &str) -> bool {
    // antigravity-auth's isRetiredAgyModel recognizes old selectors, wire IDs
    // and preview aliases so that none can start a new run.
    let id = model_id.to_ascii_lowercase();
    let route = id.strip_prefix("google/").unwrap_or(&id);
    let route = route.strip_prefix("antigravity-").unwrap_or(route);
    let route = if route.starts_with("gemini-claude-") {
        &route["gemini-".len()..]
    } else {
        route
    };
    let route = route
        .strip_suffix("-preview-customtools")
        .or_else(|| route.strip_suffix("-preview"))
        .unwrap_or(route);
    let family_has_suffix = |family: &str, efforts: &[&str]| {
        route == family
            || route
                .strip_prefix(family)
                .and_then(|suffix| suffix.strip_prefix('-'))
                .is_some_and(|suffix| efforts.contains(&suffix))
    };
    let retired_claude = ["claude-opus-4-6", "claude-sonnet-4-6"]
        .iter()
        .any(|&family| {
            route.strip_prefix(family).is_some_and(|suffix| {
                let suffix = suffix.strip_prefix("-thinking").unwrap_or(suffix);
                matches!(suffix, "" | "-minimal" | "-low" | "-medium" | "-high")
            })
        });
    route.contains("image")
        || retired_claude
        || family_has_suffix("gemini-3.1-pro", &["low", "high"])
        || family_has_suffix("gemini-3.5-flash", &["low", "medium", "high", "extra-low"])
        || family_has_suffix("gemini-3.6-flash", &["low", "medium", "high", "tiered"])
        || family_has_suffix("gemini-3.7-flash", &["low", "medium", "high", "tiered"])
        || route.starts_with("gemini-3.8-flash")
        || ["gemini-4-argon", "gpt-oss-120b"].iter().any(|&family| {
            route == family
                || route
                    .strip_prefix(family)
                    .is_some_and(|s| s.starts_with('-'))
        })
        || matches!(route, "gemini-3-flash-agent" | "gemini-pro-agent")
}

#[cfg(test)]
#[path = "route_tests.rs"]
mod tests;
