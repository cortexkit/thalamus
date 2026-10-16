//! Pure local parsing only. Successful syntax never implies capability or consent.
use serde::{Deserialize, Serialize};

pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Host {
    Opencode,
    Pi,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DreamTask {
    MapMemories,
    Verify,
    VerifyBroad,
    Curate,
    CompressCues,
    ClassifyMemories,
    Retrospective,
    MaintainDocs,
    EvaluateSmartNotes,
    ReviewUserMemories,
    PromotePrimers,
    RefreshPrimers,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageRange {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Recomp {
    Full,
    Range { range: MessageRange },
    UpgradeGuidance,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Rescore {
    Preview {
        scope: PreviewScope,
    },
    Confirm {
        snapshot_id: String,
    },
    Status,
    Pause,
    Resume,
    Cancel,
    /// One ID is a job; two IDs select a compartment revision. `base` in the
    /// second position is intentionally ambiguous until MC resolves the ID kind.
    Undo {
        id: String,
        revision: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreviewScope {
    Session,
    Project,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmbedAction {
    Status,
    Start,
    Pause,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    Status { diagnostics: bool },
    Recomp { plan: Recomp },
    Rescore { control: Rescore },
    Wrapup { messages_to_keep: u64 },
    Flush,
    Dream { task: Option<DreamTask> },
    Embed { action: EmbedAction },
    Todos,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRefusal {
    pub usage: String,
}

pub fn usage(host: Host, name: &str) -> &'static str {
    match name {
        "ctx-status" if host == Host::Opencode => "/ctx-status [diagnostics]",
        "ctx-status" => "/ctx-status",
        "ctx-recomp" => "/ctx-recomp [<start>-<end> | --upgrade]",
        "ctx-rescore" => "/ctx-rescore [--project | confirm <snapshot-id> | status | pause | resume | cancel | undo <job-id> [base] | undo <compartment-id> <revision-id|base>]",
        "ctx-wrapup" => "/ctx-wrapup [messages_to_keep]",
        "ctx-flush" => "/ctx-flush",
        "ctx-dream" => "/ctx-dream [task]",
        "ctx-embed" => "/ctx-embed [start|pause]",
        "todos" => "/todos",
        _ => "unknown MC UI command",
    }
}

fn positive_safe_integer(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= MAX_SAFE_INTEGER)
}

fn parse_status(host: Host, args: &str) -> Option<Command> {
    match args {
        "" => Some(Command::Status { diagnostics: false }),
        arg if host == Host::Opencode && arg.eq_ignore_ascii_case("diagnostics") => {
            Some(Command::Status { diagnostics: true })
        }
        _ => None,
    }
}

fn parse_recomp(args: &str) -> Option<Command> {
    let plan = match args {
        "" => Recomp::Full,
        "--upgrade" => Recomp::UpgradeGuidance,
        _ => {
            let (start, end) = args.split_once('-')?;
            let (start, end) = (positive_safe_integer(start)?, positive_safe_integer(end)?);
            if end < start {
                return None;
            }
            Recomp::Range {
                range: MessageRange { start, end },
            }
        }
    };
    Some(Command::Recomp { plan })
}

fn parse_rescore(args: &str) -> Option<Command> {
    let words: Vec<_> = args.split_ascii_whitespace().collect();
    let control = match words.as_slice() {
        [] => Rescore::Preview {
            scope: PreviewScope::Session,
        },
        ["--project"] => Rescore::Preview {
            scope: PreviewScope::Project,
        },
        ["confirm", id] => Rescore::Confirm {
            snapshot_id: (*id).into(),
        },
        ["status"] => Rescore::Status,
        ["pause"] => Rescore::Pause,
        ["resume"] => Rescore::Resume,
        ["cancel"] => Rescore::Cancel,
        ["undo", id] => Rescore::Undo {
            id: (*id).into(),
            revision: None,
        },
        ["undo", id, revision] => Rescore::Undo {
            id: (*id).into(),
            revision: Some((*revision).into()),
        },
        _ => return None,
    };
    Some(Command::Rescore { control })
}

fn parse_wrapup(args: &str) -> Option<Command> {
    Some(Command::Wrapup {
        messages_to_keep: if args.is_empty() {
            20
        } else {
            positive_safe_integer(args)?
        },
    })
}

fn parse_flush(host: Host, args: &str) -> Option<Command> {
    (host == Host::Pi || args.is_empty()).then_some(Command::Flush)
}

fn parse_dream(args: &str) -> Option<Command> {
    let task = if args.is_empty() {
        None
    } else {
        Some(serde_json::from_value(serde_json::Value::String(args.into())).ok()?)
    };
    Some(Command::Dream { task })
}

fn parse_embed(args: &str) -> Option<Command> {
    Some(Command::Embed {
        action: match args {
            "" => EmbedAction::Status,
            "start" => EmbedAction::Start,
            "pause" => EmbedAction::Pause,
            _ => return None,
        },
    })
}

fn parse_todos(host: Host, _args: &str) -> Option<Command> {
    (host == Host::Pi).then_some(Command::Todos)
}

/// `name` excludes the slash. Only ASCII command whitespace is normalized in
/// both implementations; IDs are opaque nonempty tokens, never shell fragments.
pub fn parse(host: Host, name: &str, args: &str) -> Result<Command, UsageRefusal> {
    let args = args.trim_matches(|c: char| c.is_ascii_whitespace());
    let parsed = match name {
        "ctx-status" => parse_status(host, args),
        "ctx-recomp" => parse_recomp(args),
        "ctx-rescore" => parse_rescore(args),
        "ctx-wrapup" => parse_wrapup(args),
        "ctx-flush" => parse_flush(host, args),
        "ctx-dream" => parse_dream(args),
        "ctx-embed" => parse_embed(args),
        "todos" => parse_todos(host, args),
        _ => None,
    };
    parsed.ok_or_else(|| UsageRefusal {
        usage: usage(host, name).into(),
    })
}
