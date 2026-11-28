//! The token counts a `session.entries` page or a notice may carry (contract W4.11):
//! each text part's and finished tool part's count, each delivered send's count, and an
//! assistant step's reasoning estimate.
//!
//! Rule ids such as W4.11 or W7 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! A compaction provider budgets a session's history by these counts. Without them it
//! counts only the text it can see, which leaves out reasoning a host keeps in signed or
//! encrypted form: on Anthropic routes thinking is billed inside the step's output
//! tokens and never reported on its own, so the provider would weigh kept thinking by
//! its short visible summary and never clear it.
//!
//! Counts go only on the copies of entries that leave in a page or a notice. The entries
//! a step plans and renders from never carry them, and no checksum covers them (W7), so
//! counting can't change a request the runner sends.
//!
//! Every count of a session uses one family, [`TokenFamily::for_model`] of its model,
//! the same family a notice's `system_tokens` and `tools_tokens` are counted with
//! (`super::session::SurfaceCounts`). A page or notice carrying any count names that
//! family (`token_family`): a reader treats counts that come without one as unknown.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use cortexkit_compaction_view::tags::tag_prefix;
use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::tokens::{PartTokens, ReasoningTokens, TokenCount};

/// How many entries' counts a [`Cache`] keeps. A provider reads a session's newest
/// entries again and again (each notice, each page after it), so a few thousand cover
/// every session a runner serves at once without counting their text twice.
const CACHED_ENTRIES: usize = 4096;

/// The counting rules a session's counts are made under: the tokenizer family of its
/// model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenFamily {
    family: cortexkit_tokens::Family,
    /// What a page or notice names as its `token_family`: the family and its counting
    /// revision, as `claude-v5/1`. A count is comparable only with counts under the same
    /// label.
    pub label: String,
    /// Whether the family is the model's own tokenizer rather than a stand-in, such as
    /// o200k for a model the name rules don't know (`token_family_exact`).
    pub exact: bool,
}

impl TokenFamily {
    /// The family `model`'s text is counted with.
    pub fn for_model(model: &ModelRef) -> Self {
        let choice = cortexkit_tokens::family_for_model(&model.model);
        Self {
            family: choice.family,
            label: choice.family.token_family(),
            exact: choice.exact,
        }
    }

    /// The content tokens of `text`, with no message frame. `None` when the family's
    /// vocabulary isn't built into this binary.
    pub fn count(&self, text: &str) -> Option<u64> {
        cortexkit_tokens::count(self.family, text)
    }
}

/// Counts already made, by family and entry checksum. The checksum covers the entry's
/// role and every part's content and number (`tag`), which is everything a count reads
/// apart from the step's reported usage, so a changed entry is counted again and an
/// unchanged one never is (W4.11 "Part stability").
#[derive(Debug, Default)]
pub struct Cache {
    kept: Mutex<Kept>,
}

#[derive(Debug, Default)]
struct Kept {
    counted: HashMap<(String, cortexkit_role_compaction::Digest), Arc<Counted>>,
    /// Keys in the order they were counted, the oldest dropped first.
    order: VecDeque<(String, cortexkit_role_compaction::Digest)>,
}

impl Cache {
    /// Counting under `model`'s family, keeping what it counts here.
    pub fn counting(&self, model: &ModelRef) -> Counting<'_> {
        Counting {
            family: TokenFamily::for_model(model),
            cache: self,
        }
    }

    fn counted(&self, family: &TokenFamily, entry: &Entry) -> Arc<Counted> {
        let key = (family.label.clone(), entry.digest.clone());
        if let Some(counted) = self.kept.lock().expect("count cache").counted.get(&key) {
            return counted.clone();
        }
        // Counted without the lock: a long transcript's first page counts every entry.
        let counted = Arc::new(Counted::new(family, entry));
        let mut kept = self.kept.lock().expect("count cache");
        if kept.counted.insert(key.clone(), counted.clone()).is_none() {
            kept.order.push_back(key);
        }
        while kept.order.len() > CACHED_ENTRIES {
            if let Some(oldest) = kept.order.pop_front() {
                kept.counted.remove(&oldest);
            }
        }
        counted
    }
}

/// A session's counting: its family and the counts already made.
pub struct Counting<'a> {
    family: TokenFamily,
    cache: &'a Cache,
}

impl Counting<'_> {
    pub fn family(&self) -> &TokenFamily {
        &self.family
    }

    /// Put the counts of `full`, an entry in full form, on `formed`, the same entry in
    /// the form a page or notice sends it (full or compact): compacting keeps every part,
    /// in order, so the counts made from the full parts line up with the formed ones.
    pub fn add(&self, full: &Entry, formed: &mut Entry) {
        let counted = self.cache.counted(&self.family, full);
        for (part, counts) in formed.parts.iter_mut().zip(&counted.parts) {
            part.tokens = (!part.omitted).then_some(counts.tokens).flatten();
            if let PartBody::Tool(tool) = &mut part.body {
                for (delivered, count) in tool.delivered_mut().iter_mut().zip(&counts.delivered) {
                    delivered.tokens = if part.omitted {
                        None
                    } else {
                        count.map(TokenCount::new)
                    };
                }
            }
        }
        formed.reasoning_tokens = reasoning(full, &counted);
    }
}

/// Whether `entry` carries any count: a part's, a delivered send's or its reasoning's.
pub fn carries_counts(entry: &Entry) -> bool {
    entry.reasoning_tokens.is_some()
        || entry.parts.iter().any(|part| {
            part.tokens.is_some()
                || matches!(&part.body, PartBody::Tool(tool)
                    if tool.delivered().is_some_and(|sent| sent.iter().any(|delivered| delivered.tokens.is_some())))
        })
}

/// Take every count off `entry`: a notice over its budget sends its entries without
/// counts before it leaves the entries out (W4.11 "Notice budget").
pub fn strip_counts(entry: &mut Entry) {
    entry.reasoning_tokens = None;
    for part in &mut entry.parts {
        part.tokens = None;
        if let PartBody::Tool(tool) = &mut part.body {
            for delivered in tool.delivered_mut() {
                delivered.tokens = None;
            }
        }
    }
}

/// What counting one entry gives: each part's counts, in part order, and the count of
/// everything the step generated besides its reasoning.
#[derive(Debug)]
struct Counted {
    parts: Vec<PartCounts>,
    /// For an assistant entry: its text and its tool calls' inputs, as counted for their
    /// parts. `None` when a part the step generated has no counting rule (a file, a kind
    /// this runner doesn't know), since its reasoning can't then be told apart.
    generated: Option<u64>,
}

#[derive(Debug, Default)]
struct PartCounts {
    tokens: Option<PartTokens>,
    /// For a tool part: each delivered send's count, in delivery order.
    delivered: Vec<Option<u64>>,
}

impl Counted {
    fn new(family: &TokenFamily, entry: &Entry) -> Self {
        let parts = entry
            .parts
            .iter()
            .map(|part| part_counts(family, part))
            .collect();
        let generated = match entry.role {
            Role::Assistant => generated(family, entry),
            _ => None,
        };
        Self { parts, generated }
    }
}

/// A part's counts over its full content as the runner renders it to the model provider
/// (W4.11 "Coverage"): a text part with its tag prefix, a finished tool call's name and
/// arguments, and its result with its tag prefix and the sends delivered with it.
/// Reasoning has no per-part count. Files and attachments are counted by the reading
/// model's image rule, which needs an image's dimensions that the host's stored row
/// doesn't give, so a file part, and a result with attachments, get none rather than a
/// count that leaves them out.
fn part_counts(family: &TokenFamily, part: &Part) -> PartCounts {
    match &part.body {
        PartBody::Text { text } => PartCounts {
            tokens: family.count(&prefixed(part, text)).map(PartTokens::count),
            delivered: Vec::new(),
        },
        PartBody::Tool(tool) => {
            let delivered: Vec<Option<u64>> = tool
                .delivered()
                .unwrap_or_default()
                .iter()
                .map(|delivered| family.count(delivered.text.as_deref()?))
                .collect();
            PartCounts {
                tokens: tool_tokens(family, part, tool, &delivered),
                delivered,
            }
        }
        _ => PartCounts::default(),
    }
}

/// A tool part's `{input, output}`, once its result exists: a running call has none.
fn tool_tokens(
    family: &TokenFamily,
    part: &Part,
    tool: &ToolPart,
    delivered: &[Option<u64>],
) -> Option<PartTokens> {
    let finished = matches!(
        tool.status,
        ToolStatus::Completed | ToolStatus::Error | ToolStatus::Denied
    );
    if !finished || !tool.attachments().is_empty() {
        return None;
    }
    let output = tool.output.as_deref()?;
    let output =
        family.count(&prefixed(part, output))? + delivered.iter().copied().sum::<Option<u64>>()?;
    Some(PartTokens::tool(call_tokens(family, tool)?, output))
}

/// A tool call's name and arguments, the arguments as JSON.
fn call_tokens(family: &TokenFamily, tool: &ToolPart) -> Option<u64> {
    let arguments = serde_json::to_string(&tool.input).ok()?;
    Some(family.count(&tool.name)? + family.count(&arguments)?)
}

/// `text` as the runner renders it for `part`: after the part's tag prefix when it has
/// a number. (A result with no text renders a label such as `[image]` instead, but such
/// a result has attachments and isn't counted.)
fn prefixed(part: &Part, text: &str) -> String {
    match part.tag {
        Some(tag) => format!("{}{text}", tag_prefix(tag)),
        None => text.to_owned(),
    }
}

/// What an assistant step generated besides its reasoning: its text parts as counted
/// (the model writes the tag prefix itself, which the runner cleans from the stored
/// reply and renders again) and every tool call's name and arguments, a running call's
/// too. `None` when a part has no counting rule.
fn generated(family: &TokenFamily, entry: &Entry) -> Option<u64> {
    let mut total = 0;
    for part in &entry.parts {
        total += match &part.body {
            PartBody::Reasoning { .. } => 0,
            PartBody::Text { text } => family.count(&prefixed(part, text))?,
            PartBody::Tool(tool) => call_tokens(family, tool)?,
            _ => return None,
        };
    }
    Some(total)
}

/// An assistant step's reasoning estimate (W4.11 "Reasoning estimate"), never measured:
/// the reasoning tokens the model provider reported on their own, else the step's output
/// tokens less everything else it generated ([`generated`]). `None` when neither is
/// known, and for an entry with no reasoning part, which keeps no reasoning to weigh: a
/// step that thought without its host keeping the thinking costs nothing to send again.
fn reasoning(entry: &Entry, counted: &Counted) -> Option<ReasoningTokens> {
    if !matches!(entry.role, Role::Assistant)
        || !entry
            .parts
            .iter()
            .any(|part| matches!(part.body, PartBody::Reasoning { .. }))
    {
        return None;
    }
    let usage = entry.usage.as_ref()?;
    let count = match usage.reasoning_tokens {
        Some(reported) => reported,
        None => cortexkit_tokens::reasoning::generated(
            cortexkit_tokens::reasoning::StepUsage {
                output: usage.output_tokens?,
                reasoning: None,
            },
            counted.generated?,
        ),
    };
    Some(ReasoningTokens::new(count, false))
}

#[cfg(test)]
mod tests;
