use crate::Error;
use std::{ffi::OsString, path::PathBuf};
use subc_protocol::manifest::{
    build_provenance_from_source, BuildGitShaSource, GitTreeState, ManifestProvenance,
};

// The conformance probe builds the shipping entry point against this library.
pub use cortexkit_cli_output as output;

/// One flag a usage lists, with its one-line description.
#[derive(Debug, Clone, Copy)]
pub struct HelpOption {
    pub spec: &'static str,
    pub description: &'static str,
}

/// One subcommand a parent usage lists, with its one-line summary and options.
#[derive(Debug, Clone, Copy)]
pub struct HelpSubcommand {
    pub name: &'static str,
    pub summary: &'static str,
    pub synopsis: &'static str,
    pub options: &'static [HelpOption],
}

/// One top-level command: the single table both help text and dispatch read.
#[derive(Debug, Clone, Copy)]
pub struct HelpCommand {
    pub name: &'static str,
    pub summary: &'static str,
    pub synopsis: &'static [&'static str],
    pub options: &'static [HelpOption],
    pub subcommands: &'static [HelpSubcommand],
    pub make: fn(Vec<OsString>) -> Command,
}

const HELP_FLAG: HelpOption = HelpOption {
    spec: "--help, -h",
    description: "Print this usage and exit.",
};

fn make_restore_install(args: Vec<OsString>) -> Command {
    Command::RestoreInstall(args)
}
fn make_restore(args: Vec<OsString>) -> Command {
    Command::Restore(args)
}
fn make_session_rows(args: Vec<OsString>) -> Command {
    Command::SessionRows(args)
}
fn make_install_moved_view(args: Vec<OsString>) -> Command {
    Command::InstallMovedView(args)
}
fn make_install_moved_rows(args: Vec<OsString>) -> Command {
    Command::InstallMovedRows(args)
}
fn make_pi_head(args: Vec<OsString>) -> Command {
    Command::PiHead(args)
}
fn make_move_sessions(args: Vec<OsString>) -> Command {
    Command::MoveSessions(args)
}
fn make_launch_digests(args: Vec<OsString>) -> Command {
    Command::LaunchDigests(args)
}
fn make_model_facts(args: Vec<OsString>) -> Command {
    Command::ModelFacts(args)
}
fn make_stage_compatibility(args: Vec<OsString>) -> Command {
    Command::StageCompatibility(args)
}
fn make_restore_agents(args: Vec<OsString>) -> Command {
    Command::RestoreAgents(args)
}
fn make_retention_apply(args: Vec<OsString>) -> Command {
    Command::RetentionApply(args)
}
fn make_harness_move(args: Vec<OsString>) -> Command {
    Command::HarnessMove(args)
}
fn make_harness(args: Vec<OsString>) -> Command {
    Command::Harness(args)
}
fn make_reclaim_lines(args: Vec<OsString>) -> Command {
    Command::ReclaimLines(args)
}
fn make_repair_hidden_pi_replies(args: Vec<OsString>) -> Command {
    Command::RepairHiddenPiReplies(args)
}

/// Every operator command. Dispatch (`parse`) finds its entry here, and every usage
/// string is built from here, so help cannot drift from what the binary accepts.
/// A new command must add an entry with its own usage, or the help census fails.
pub const COMMANDS: &[HelpCommand] = &[
    HelpCommand {
        name: "--causes",
        summary: "Print the module's cause list as JSON.",
        synopsis: &["--causes"],
        options: &[HELP_FLAG],
        subcommands: &[],
        make: |_| Command::Causes,
    },
    HelpCommand {
        name: "--manifest",
        summary: "Print the registration manifest as JSON (built-in defaults, no hosts started).",
        synopsis: &["--manifest"],
        options: &[HELP_FLAG],
        subcommands: &[],
        make: |_| Command::Manifest,
    },
    HelpCommand {
        name: thalamus_high_water::restore_install::SUBCOMMAND,
        summary: "Place one restored store file over the live store (offline); for a whole backup use restore.",
        synopsis: &["restore-install <restored-db> [--into <dir>] [--from-backup | --rollback-snapshot]"],
        options: &[
            HelpOption { spec: "<restored-db>", description: "The Engram-restored SQLite file to place." },
            HelpOption { spec: "--into <dir>", description: "The live data directory (defaults to the module's data directory)." },
            HelpOption { spec: "--from-backup", description: "The file is from a backup: the next start removes the sessions that were never to be backed up, and sends nothing that still waited in line." },
            HelpOption { spec: "--rollback-snapshot", description: "Place a local rollback snapshot (no backup marker)." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_restore_install,
    },
    HelpCommand {
        name: thalamus_high_water::restore_install::command::RESTORE,
        summary: "Take the chats of a backup into use, or go back to those from before (offline).",
        synopsis: &[
            "restore --here [--json] [--run <id> | --into <dir>]",
            "restore <folder> [--check] [--json] [--run <id> | [--replace] [--into <dir>]]",
            "restore --undo <undo folder> [--json] [--run <id> | --into <dir>]",
        ],
        options: &[
            HelpOption { spec: "<folder>", description: "The folder that Backup and Restore put this module's part of a backup into. Stop the module first." },
            HelpOption { spec: "--here", description: "Say what a restore would lose on this computer, without placing anything." },
            HelpOption { spec: "--check", description: "Try the restore without placing anything. Chats on this computer stay, including what was waiting in them." },
            HelpOption { spec: "--replace", description: "Go ahead even if the store on this computer cannot be read. The unreadable store goes into the undo folder." },
            HelpOption { spec: "--undo <undo folder>", description: "Go back: put the chats and files of that undo folder in place again. What is there now moves to an undo folder of its own." },
            HelpOption { spec: "--json", description: "Print progress lines while it works, then the answer as one JSON object on the last line." },
            HelpOption { spec: "--into <dir>", description: "The live data directory (defaults to the module's data directory)." },
            HelpOption { spec: "--run <id>", description: "The restore run of the CortexKit service that this step belongs to. The service then says which folders count and where the data lies." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_restore,
    },
    HelpCommand {
        name: crate::session_rows::SUBCOMMAND,
        summary: "List saved session rows offline (prints JSON lines).",
        synopsis: &[
            "session-rows --harness pi --file <journal> --session <id> [--head]",
            "session-rows --rows <rows.jsonl>",
        ],
        options: &[
            HelpOption { spec: "--harness <name>", description: "The session's harness; 'pi' for a Pi journal." },
            HelpOption { spec: "--file <journal>", description: "The Pi session journal to read (with --harness pi)." },
            HelpOption { spec: "--session <id>", description: "The session to list (Pi journal form)." },
            HelpOption { spec: "--head", description: "Print the branch head (cursor, model and rules) instead of rows." },
            HelpOption { spec: "--rows <rows.jsonl>", description: "A moved OpenCode 2 session's rows file to list." },
            HelpOption { spec: "--holder <file>", description: "Legacy holder-backed source (refused; read from a private copy instead)." },
            HelpOption { spec: "--model <provider/id>", description: "Legacy holder model (only with the refused holder form)." },
            HelpOption { spec: "--directory <dir>", description: "Legacy holder directory (only with the refused holder form)." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_session_rows,
    },
    HelpCommand {
        name: crate::moved_view::SUBCOMMAND,
        summary: "Install a moved session's first view (offline).",
        synopsis: &["install-moved-view --data <module data folder> --session <id> --from <file>"],
        options: &[
            HelpOption { spec: "--data <module data folder>", description: "The module data folder holding moved-views/." },
            HelpOption { spec: "--session <id>", description: "The moved session id." },
            HelpOption { spec: "--from <file>", description: "The provider's answer file ({\"view\", \"tag_checkpoint\"})." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_install_moved_view,
    },
    HelpCommand {
        name: crate::moved_rows::SUBCOMMAND,
        summary: "Install a moved session's rows file (offline).",
        synopsis: &["install-moved-rows --data <module data folder> --session <id> --from <rows.jsonl>"],
        options: &[
            HelpOption { spec: "--data <module data folder>", description: "The module data folder holding moved-rows/." },
            HelpOption { spec: "--session <id>", description: "The moved session id." },
            HelpOption { spec: "--from <rows.jsonl>", description: "The rows file to check and install." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_install_moved_rows,
    },
    HelpCommand {
        name: crate::pi_hosted::SUBCOMMAND,
        summary: "Manage hosted Pi heads.",
        synopsis: &["pi-head <subcommand> [options]"],
        options: &[],
        subcommands: &[
            HelpSubcommand {
                name: "add",
                summary: "List a Pi head.",
                synopsis: "pi-head add --data <module data folder> --name <head> --session-file <file>",
                options: &[
                    HelpOption { spec: "--data <module data folder>", description: "The module data folder holding the listing." },
                    HelpOption { spec: "--name <head>", description: "The head name (lowercase, digits, - and _, at most 40)." },
                    HelpOption { spec: "--session-file <file>", description: "The Pi session file Pi resumes." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "remove",
                summary: "Unlist a Pi head.",
                synopsis: "pi-head remove --data <module data folder> --name <head>",
                options: &[
                    HelpOption { spec: "--data <module data folder>", description: "The module data folder holding the listing." },
                    HelpOption { spec: "--name <head>", description: "The listed head to remove." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "list",
                summary: "List hosted Pi heads (prints JSON lines).",
                synopsis: "pi-head list --data <module data folder>",
                options: &[
                    HelpOption { spec: "--data <module data folder>", description: "The module data folder holding the listing." },
                    HELP_FLAG,
                ],
            },
        ],
        make: make_pi_head,
    },
    HelpCommand {
        name: crate::move_sessions::SUBCOMMAND,
        summary: "Move sessions from another runner's store (offline, prints JSON).",
        synopsis: &["move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]"],
        options: &[
            HelpOption { spec: "--from <store>", description: "The other runner's store.db (read-only)." },
            HelpOption { spec: "--to <store>", description: "This module's store.db (written)." },
            HelpOption { spec: "--runner-from <module>", description: "The module id the sessions move from." },
            HelpOption { spec: "--session <id>", description: "A host session id to move (repeatable)." },
            HelpOption { spec: "--harness <name>", description: "The sessions' harness (default pi)." },
            HelpOption { spec: "--dry-run", description: "Plan the copy without writing." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_move_sessions,
    },
    HelpCommand {
        name: crate::holder_launch::digest::SUBCOMMAND,
        summary: "Print this build's launch and plugin digests (prints JSON).",
        synopsis: &["launch-digests --data <module data folder>"],
        options: &[
            HelpOption { spec: "--data <module data folder>", description: "The module data folder whose configuration to digest." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_launch_digests,
    },
    HelpCommand {
        name: crate::model_facts::SUBCOMMAND,
        summary: "Render model facts and an OpenCode model list from saved catalog replies (offline).",
        synopsis: &["model-facts <subcommand> [options]"],
        options: &[],
        subcommands: &[HelpSubcommand {
            name: "render",
            summary: "Render both files without contacting Fusiform.",
            synopsis: "model-facts render --catalog <dir> --base <file> --out <dir> [--diff]",
            options: &[
                HelpOption { spec: "--catalog <dir>", description: "Saved catalog.get JSON replies, with ordinary pages in filename order." },
                HelpOption { spec: "--base <file>", description: "The models.dev JSON file to use as the OpenCode base." },
                HelpOption { spec: "--out <dir>", description: "Output directory for the two content-addressed files." },
                HelpOption { spec: "--diff", description: "Print changed facts model by model before the output filenames." },
                HELP_FLAG,
            ],
        }],
        make: make_model_facts,
    },
    HelpCommand {
        name: crate::staging::SUBCOMMAND,
        summary: "Judge held hosts against a candidate configuration (prints JSON).",
        synopsis: &["stage-compatibility --holders <folder> --data <candidate configuration folder>"],
        options: &[
            HelpOption { spec: "--holders <folder>", description: "The held holder records folder." },
            HelpOption { spec: "--data <candidate configuration folder>", description: "The candidate's module data folder." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_stage_compatibility,
    },
    HelpCommand {
        name: crate::agent_streams::command::SUBCOMMAND,
        summary: "Preview and rebuild agent streams (prints JSON).",
        synopsis: &["restore-agents --connection <connection-file> [--session <session-ref>]... [--dry-run]"],
        options: &[
            HelpOption { spec: "--connection <connection-file>", description: "The daemon connection file." },
            HelpOption { spec: "--session <session-ref>", description: "A session to rebuild (repeatable; all when omitted)." },
            HelpOption { spec: "--dry-run", description: "Print the plan without rebuilding." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_restore_agents,
    },
    HelpCommand {
        name: crate::retention_apply_command::SUBCOMMAND,
        summary: "Apply a retention policy to existing sessions (prints JSON counts and skips).",
        synopsis: &["retention-apply --connection <connection-file> --owner-module <id> --policy-json <json> --sessions-file <path> [--dry-run]"],
        options: &[
            HelpOption { spec: "--connection <connection-file>", description: "The daemon connection file." },
            HelpOption { spec: "--owner-module <id>", description: "The sessions' exact reserved owner module ID." },
            HelpOption { spec: "--policy-json <json>", description: "The retention policy object." },
            HelpOption { spec: "--sessions-file <path>", description: "A text file with one session reference per line." },
            HelpOption { spec: "--dry-run", description: "Report outcomes without writing policies." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_retention_apply,
    },
    HelpCommand {
        name: crate::harness_move_command::SUBCOMMAND,
        summary: "Translate, abort or reset a harness move via the running module (prints JSON reply).",
        synopsis: &["harness-move <subcommand> [options]"],
        options: &[],
        subcommands: &[
            HelpSubcommand {
                name: "translate",
                summary: "Move a session to another harness via the module.",
                synopsis: "harness-move translate --subc <connection-file> --session-ref <ref> --to claude-code|opencode2 --model <[provider/]id> [--session-name <name>] [--through-mid <mid>] [--dry-run]",
                options: &[
                    HelpOption { spec: "--subc <connection-file>", description: "The daemon connection file." },
                    HelpOption { spec: "--session-ref <ref>", description: "The session reference to move." },
                    HelpOption { spec: "--to claude-code|opencode2", description: "The harness to move to." },
                    HelpOption { spec: "--model <[provider/]id>", description: "The model for the moved session." },
                    HelpOption { spec: "--session-name <name>", description: "The new session's route name for --to claude-code; refused for opencode2, which names its own." },
                    HelpOption { spec: "--through-mid <mid>", description: "The wrap-up message id (required unless --dry-run)." },
                    HelpOption { spec: "--dry-run", description: "Validate without moving." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "abort",
                summary: "Abort a harness move.",
                synopsis: "harness-move abort --subc <connection-file> --session-ref <ref>",
                options: &[
                    HelpOption { spec: "--subc <connection-file>", description: "The daemon connection file." },
                    HelpOption { spec: "--session-ref <ref>", description: "The session reference whose move to abort." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "reset-destination",
                summary: "Reset an unused destination left by an aborted harness move.",
                synopsis: "harness-move reset-destination --subc <connection-file> --session-ref <ref> --source-ref <ref>",
                options: &[
                    HelpOption { spec: "--subc <connection-file>", description: "The daemon connection file." },
                    HelpOption { spec: "--session-ref <ref>", description: "The abandoned destination's session reference." },
                    HelpOption { spec: "--source-ref <ref>", description: "The matching source session reference." },
                    HELP_FLAG,
                ],
            },
        ],
        make: make_harness_move,
    },
    HelpCommand {
        name: crate::harness_command::SUBCOMMAND,
        summary: "Show, install or remove the agent programs that chats run on.",
        synopsis: &["harness <subcommand> [options]"],
        options: &[],
        subcommands: &[
            HelpSubcommand {
                name: "status",
                summary: "Show which agent programs are on this computer.",
                synopsis: "harness status [--json] [--subc <connection-file>]",
                options: &[
                    HelpOption { spec: "--json", description: "Print the replies as JSON, one per line, and nothing else." },
                    HelpOption { spec: "--subc <connection-file>", description: "The connection file of the CortexKit service, if not the usual one." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "install",
                summary: "Install an agent program and show the progress.",
                synopsis: "harness install claude-code|antigravity|opencode|pi [--json] [--subc <connection-file>]",
                options: &[
                    HelpOption { spec: "claude-code|antigravity|opencode|pi", description: "The program to install or remove." },
                    HelpOption { spec: "--json", description: "Print the replies as JSON, one per line, and nothing else." },
                    HelpOption { spec: "--subc <connection-file>", description: "The connection file of the CortexKit service, if not the usual one." },
                    HELP_FLAG,
                ],
            },
            HelpSubcommand {
                name: "remove",
                summary: "Remove the copies of an agent program that CortexKit installed.",
                synopsis: "harness remove claude-code|antigravity|opencode|pi [--json] [--subc <connection-file>]",
                options: &[
                    HelpOption { spec: "claude-code|antigravity|opencode|pi", description: "The program to install or remove." },
                    HelpOption { spec: "--json", description: "Print the replies as JSON, one per line, and nothing else." },
                    HelpOption { spec: "--subc <connection-file>", description: "The connection file of the CortexKit service, if not the usual one." },
                    HELP_FLAG,
                ],
            },
        ],
        make: make_harness,
    },
    HelpCommand {
        name: crate::reclaim_lines::SUBCOMMAND,
        summary: "Delete dead history lines offline.",
        synopsis: &["reclaim-lines --data <module data folder> [--dry-run]"],
        options: &[
            HelpOption { spec: "--data <module data folder>", description: "The module's data folder, which holds store.db." },
            HelpOption { spec: "--dry-run", description: "Count what would be removed without writing." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_reclaim_lines,
    },
    HelpCommand {
        name: crate::repair_hidden_pi_replies::SUBCOMMAND,
        summary: "Check or repair index rows for historical replies Pi hid after intake.",
        synopsis: &[
            "repair-hidden-pi-replies --data <module data folder> --session <session_ref> [--apply]",
            "repair-hidden-pi-replies --connection <file> --session <session_ref> --ordinal <n> [--ordinal <n> …] [--apply]",
        ],
        options: &[
            HelpOption { spec: "--data <module data folder>", description: "The stopped module's data folder, which holds store.db." },
            HelpOption { spec: "--connection <file>", description: "The daemon connection file. Repair the listed ordinals while the module is running." },
            HelpOption { spec: "--session <session_ref>", description: "The runner session reference, not Pi's native id." },
            HelpOption { spec: "--ordinal <n>", description: "One index ordinal to check or repair online. Repeat for up to 256 distinct ordinals." },
            HelpOption { spec: "--apply", description: "Write the repair (requires operator confirmation online). Without this flag, report what would change." },
            HELP_FLAG,
        ],
        subcommands: &[],
        make: make_repair_hidden_pi_replies,
    },
];

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Help,
    Version,
    MigrationChains,
    Causes,
    Manifest,
    Run(PathBuf),
    /// `restore-install` and the arguments after it, which its own parser reads.
    RestoreInstall(Vec<OsString>),
    /// `restore` and the arguments after it, which its own parser reads.
    Restore(Vec<OsString>),
    /// `session-rows` and the arguments after it, which its own parser reads.
    SessionRows(Vec<OsString>),
    /// `install-moved-view` and the arguments after it, which its own parser reads.
    InstallMovedView(Vec<OsString>),
    /// `install-moved-rows` and the arguments after it, which its own parser reads.
    InstallMovedRows(Vec<OsString>),
    /// `pi-head` and the arguments after it, which its own parser reads.
    PiHead(Vec<OsString>),
    /// `move-sessions` and the arguments after it, which its own parser reads.
    MoveSessions(Vec<OsString>),
    /// `launch-digests` and the arguments after it: the launch and plugin digests this
    /// build gives each held host of a module data folder, printed without launching.
    LaunchDigests(Vec<OsString>),
    ModelFacts(Vec<OsString>),
    /// Read-only placement decision from holder records and candidate configuration.
    StageCompatibility(Vec<OsString>),
    /// `restore-agents` and the arguments after it, which its own parser reads.
    RestoreAgents(Vec<OsString>),
    /// `retention-apply` and the arguments after it, which its own parser reads.
    RetentionApply(Vec<OsString>),
    HarnessMove(Vec<OsString>),
    /// `harness` and the arguments after it, which its own parser reads.
    Harness(Vec<OsString>),
    /// `reclaim-lines` and the arguments after it, which its own parser reads.
    ReclaimLines(Vec<OsString>),
    RepairHiddenPiReplies(Vec<OsString>),
    AntigravityPreToolUse(Vec<OsString>),
}

/// The second name of this program: `ck` runs `ck harness …` as `ck-harness …`.
pub const HARNESS_PROGRAM: &str = "ck-harness";

/// Whether the program was started as `program` under its second name.
pub fn is_harness_program(program: &std::ffi::OsStr) -> bool {
    let name = std::path::Path::new(program).file_stem();
    name.and_then(|name| name.to_str()).is_some_and(|name| {
        name == HARNESS_PROGRAM || cfg!(windows) && name.eq_ignore_ascii_case(HARNESS_PROGRAM)
    })
}

/// The arguments of a process started with `argv`, the program's own name included. Under
/// the second name they are those of the `harness` command.
pub fn arguments(argv: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    let mut argv = argv.into_iter();
    let harness = argv
        .next()
        .is_some_and(|program| is_harness_program(&program));
    harness
        .then(|| crate::harness_command::SUBCOMMAND.into())
        .into_iter()
        .chain(argv)
        .collect()
}

/// What `--manifest` prints: the registration, and the names under which `ck` runs this
/// program for a person. Whoever installs the module creates a second name from it; the
/// daemon doesn't need it, and its registration type has no member for it.
pub fn printed_manifest() -> serde_json::Result<String> {
    #[derive(serde::Serialize)]
    struct Face {
        name: &'static str,
        binary: &'static str,
    }
    #[derive(serde::Serialize)]
    struct Printed {
        #[serde(flatten)]
        registration: subc_protocol::manifest::ModuleManifest,
        cli_faces: [Face; 1],
    }
    serde_json::to_string(&Printed {
        registration: crate::wire::manifest(None),
        cli_faces: [Face {
            name: crate::harness_command::SUBCOMMAND,
            binary: "ck-thalamus-harness",
        }],
    })
}

pub fn is_help_arg(arg: &OsString) -> bool {
    arg.to_str().is_some_and(|s| s == "--help" || s == "-h")
}

pub fn contains_help(args: &[OsString]) -> bool {
    args.iter().any(is_help_arg)
}

pub fn is_command(name: &str) -> bool {
    COMMANDS.iter().any(|cmd| cmd.name == name)
}

pub fn command_entry(command: &str) -> Option<&'static HelpCommand> {
    COMMANDS.iter().find(|cmd| cmd.name == command)
}

pub fn is_subcommand(command: &str, sub: &str) -> bool {
    command_entry(command).is_some_and(|cmd| cmd.subcommands.iter().any(|s| s.name == sub))
}

pub fn try_top() -> String {
    "Try 'ck-thalamus-harness --help' for usage.".to_owned()
}

pub fn try_help(command: &str) -> String {
    format!("Try 'ck-thalamus-harness {command} --help' for usage.")
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct MoveInstallArgs {
    pub(crate) data: PathBuf,
    pub(crate) session: String,
    pub(crate) from: PathBuf,
}

pub(crate) fn parse_move_install(
    args: Vec<OsString>,
    command: &str,
    from_placeholder: &str,
) -> Result<MoveInstallArgs, String> {
    let try_here = || try_help(command);
    let (mut data, mut session, mut from) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .filter(|v| !v.is_empty())
                .ok_or(format!("{name} requires a value\n{}", try_here()))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => data = Some(PathBuf::from(value("--data")?)),
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session")?
                        .into_string()
                        .map_err(|_| format!("--session must be text\n{}", try_here()))?,
                )
            }
            Some("--from") if from.is_none() => from = Some(PathBuf::from(value("--from")?)),
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    Ok(MoveInstallArgs {
        data: data.ok_or(format!(
            "--data <module data folder> is required\n{}",
            try_here()
        ))?,
        session: session.ok_or(format!("--session <id> is required\n{}", try_here()))?,
        from: from.ok_or(format!(
            "--from {from_placeholder} is required\n{}",
            try_here()
        ))?,
    })
}

pub fn try_subcommand(command: &str, sub: &str) -> String {
    format!("Try 'ck-thalamus-harness {command} {sub} --help' for usage.")
}

fn format_options(options: &[HelpOption]) -> String {
    let mut out = String::from("Options:\n");
    for opt in options {
        out.push_str(&format!("  {:<40} {}\n", opt.spec, opt.description));
    }
    out.pop();
    out
}

pub fn top_usage() -> String {
    let mut out = String::from("Usage: ck-thalamus-harness --subc <connection-file> | --version | --migration-chains\nck-thalamus-harness <command> [options]\n");
    for cmd in COMMANDS {
        for synopsis in cmd.synopsis {
            out.push_str(&format!("ck-thalamus-harness {synopsis}\n"));
        }
        for sub in cmd.subcommands {
            out.push_str(&format!("ck-thalamus-harness {}\n", sub.synopsis));
        }
    }
    out.push_str("ck-thalamus-harness doctor --help\n");
    out.push_str("Holder-backed session-rows forms are refused: offline commands cannot read the module's holder credentials.\n");
    out.push_str("Options:\n");
    out.push_str("  --subc <connection-file>             Run as a daemon module with this connection file.\n");
    out.push_str("  --version, -V                        Print the build version and exit.\n");
    out.push_str(
        "  --migration-chains                   Print migration chains as JSON and exit.\n",
    );
    out.push_str("  --help, -h                           Print this usage and exit.\n");
    out.push_str("Commands:\n");
    for cmd in COMMANDS {
        out.push_str(&format!("  {:<20} {}\n", cmd.name, cmd.summary));
    }
    out.push_str("  doctor               Check the module's on-disk state.\n");
    out.pop();
    out
}

pub fn command_usage(command: &str) -> Option<String> {
    let cmd = command_entry(command)?;
    let mut out = String::new();
    if cmd.subcommands.is_empty() {
        out.push_str(&format!(
            "Usage: ck-thalamus-harness {}\n",
            cmd.synopsis.first().unwrap_or(&cmd.name)
        ));
        for extra in cmd.synopsis.iter().skip(1) {
            out.push_str(&format!("ck-thalamus-harness {extra}\n"));
        }
        out.push_str(&format_options(cmd.options));
    } else {
        out.push_str(&format!(
            "Usage: ck-thalamus-harness {command} <subcommand> [options]\n"
        ));
        for sub in cmd.subcommands {
            out.push_str(&format!("ck-thalamus-harness {}\n", sub.synopsis));
        }
        out.push_str("Subcommands:\n");
        for sub in cmd.subcommands {
            out.push_str(&format!("  {:<20} {}\n", sub.name, sub.summary));
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut merged: Vec<HelpOption> = Vec::new();
        for sub in cmd.subcommands {
            for opt in sub.options {
                if seen.insert(opt.spec) {
                    merged.push(*opt);
                }
            }
        }
        out.push_str(&format_options(&merged));
    }
    Some(out)
}

pub fn subcommand_usage(command: &str, subcommand: &str) -> Option<String> {
    let cmd = command_entry(command)?;
    let sub = cmd.subcommands.iter().find(|s| s.name == subcommand)?;
    let mut out = format!("Usage: ck-thalamus-harness {}\n", sub.synopsis);
    out.push_str(&format_options(sub.options));
    Some(out)
}

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, Error> {
    let args: Vec<OsString> = args.into_iter().collect();
    if args.first().and_then(|arg| arg.to_str()) == Some(crate::antigravity::hook::COMMAND) {
        return Ok(Command::AntigravityPreToolUse(
            args.into_iter().skip(1).collect(),
        ));
    }
    // Named commands parse their own arguments; standalone flags share the parser below.
    if let Some(cmd) = args
        .first()
        .and_then(|arg| arg.to_str())
        .filter(|name| !name.starts_with('-'))
        .and_then(command_entry)
    {
        return Ok((cmd.make)(args[1..].to_vec()));
    }
    if args.iter().any(is_help_arg) {
        return Ok(Command::Help);
    }
    let mut iter = args.into_iter().peekable();
    let mut command = None;
    while let Some(arg) = iter.next() {
        let next = match arg.to_str() {
            Some("--version" | "-V") => Command::Version,
            Some("--migration-chains") => Command::MigrationChains,
            Some("--subc") => {
                let path = iter
                    .next()
                    .filter(|p| !p.is_empty() && !p.to_string_lossy().starts_with('-'))
                    .ok_or(format!(
                        "--subc requires a connection-file path\n{}",
                        try_top()
                    ))?;
                Command::Run(path.into())
            }
            name => name
                .filter(|name| name.starts_with('-'))
                .and_then(command_entry)
                .map(|cmd| (cmd.make)(Vec::new()))
                .ok_or_else(|| {
                    format!("unknown argument: {}\n{}", arg.to_string_lossy(), try_top())
                })?,
        };
        if let Some(earlier) = command.replace(next) {
            return Err(match earlier {
                Command::Run(_) => format!("--subc given more than once\n{}", try_top()).into(),
                _ => format!("choose exactly one command\n{}", try_top()).into(),
            });
        }
    }
    command.ok_or_else(|| format!("--subc <connection-file> is required\n{}", try_top()).into())
}

pub fn version_line(version: &str, revision: &str, state: &str) -> String {
    match state {
        "clean" if revision.len() == 40 => {
            format!("ck-thalamus-harness {version} (commit {revision})")
        }
        "dirty" => format!("ck-thalamus-harness {version} (dirty)"),
        _ => format!("ck-thalamus-harness {version} (commit unknown)"),
    }
}

pub fn version() -> String {
    version_line(
        env!("CARGO_PKG_VERSION"),
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    )
}

/// Highest versions of the reported chains, including the personal-task chain that is
/// installed only in `personal.db`. This is the form `probes/rollback_floor_check.py` reads.
pub fn migration_chains() -> String {
    let chains: serde_json::Map<String, serde_json::Value> = chain_versions()
        .into_iter()
        .chain([crate::personal::tasks::db::chain_version()])
        .chain([crate::personal::notices::db::chain_version()])
        .map(|(namespace, version)| (namespace.to_string(), version.into()))
        .collect();
    serde_json::Value::Object(chains).to_string()
}

/// `store.db`'s number in the first public release, 0.1.0. Raise it by one if a new chain changes
/// what an older program reads or writes, so that the older one can't go on with the store.
const FIRST_RELEASED_STORE: u32 = 31;

/// The number that the release names for `store.db`. It rises only with a store that an older
/// program can't open, so with a later version of a chain, not with a new chain.
pub(crate) fn store_number() -> u32 {
    let later_versions: u32 = chain_versions()
        .iter()
        .map(|(_, version)| version - 1)
        .sum();
    FIRST_RELEASED_STORE + later_versions
}

/// Each migration chain a start applies to `store.db`, with its highest version.
pub fn chain_versions() -> Vec<(&'static str, u32)> {
    crate::store_schema::CHAINS
        .iter()
        .map(|&(namespace, chain)| (namespace, chain.last().map_or(0, |m| m.version)))
        .collect()
}

pub fn provenance(nonce: Option<subc_os::LaunchNonceSource>) -> ManifestProvenance {
    let revision = env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA");
    let state = env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE");
    let source = match state {
        "clean" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Clean,
        },
        "dirty" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Dirty,
        },
        "no_git_dir" => BuildGitShaSource::NoGitDir,
        _ => BuildGitShaSource::NeverDerived,
    };
    let mut provenance = build_provenance_from_source(source, None, None)
        .expect("build script emits a valid revision");
    if state == "unknown" {
        provenance.build_git_sha_absence_reason = Some(
            subc_protocol::manifest::BuildGitShaAbsenceReason::ForwardCompatibleUnknown(
                "tree_state_unknown".into(),
            ),
        );
    }
    provenance.with_launch_nonce_source(
        nonce.map(|n| subc_protocol::manifest::LaunchNonceSource::from_wire_name(n.as_str())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn move_install_arguments_are_checked_with_command_specific_hints() {
        let parse = |args: &[&str]| {
            parse_move_install(
                args.iter().map(OsString::from).collect(),
                crate::moved_rows::SUBCOMMAND,
                "<rows.jsonl>",
            )
        };
        assert_eq!(
            parse(&["--data", "d", "--session", "ses_1", "--from", "r.jsonl"]).unwrap(),
            MoveInstallArgs {
                data: "d".into(),
                session: "ses_1".into(),
                from: "r.jsonl".into(),
            }
        );
        let rejected: &[(&[&str], &str)] = &[
            (
                &["--bad", "--data", "d", "--session", "s", "--from", "f"],
                "unknown argument: --bad",
            ),
            (
                &["--data", "d", "--session", "s", "--from", "f", "--bad"],
                "unknown argument: --bad",
            ),
            (
                &[
                    "--data",
                    "d",
                    "--data",
                    "e",
                    "--session",
                    "s",
                    "--from",
                    "f",
                ],
                "unknown argument: --data",
            ),
            (
                &["--data", "", "--session", "s", "--from", "f"],
                "--data requires a value",
            ),
            (
                &["--data", "d", "--session", "s"],
                "--from <rows.jsonl> is required",
            ),
        ];
        for &(args, error) in rejected {
            assert_eq!(
                parse(args).unwrap_err(),
                format!("{error}\nTry 'ck-thalamus-harness install-moved-rows --help' for usage.")
            );
        }
        assert_eq!(
            parse_move_install(
                ["--data", "d", "--session", "s"].map(OsString::from).to_vec(),
                crate::moved_view::SUBCOMMAND,
                "<file>",
            )
            .unwrap_err(),
            "--from <file> is required\nTry 'ck-thalamus-harness install-moved-view --help' for usage."
        );
    }

    #[test]
    fn cli_is_closed_even_with_an_informational_flag() {
        for args in [
            vec!["--version", "--bad"],
            vec!["--bad", "--version"],
            vec!["--manifest", "--bad"],
            vec!["--manifest", "--subc", "x"],
            vec!["--causes", "--subc", "x"],
            vec!["--subc", "x", "--manifest"],
            vec!["--subc", "x", "--bad"],
            vec!["--subc"],
            vec![],
            vec!["--subc", "--version"],
            vec!["--subc", "x", "--subc", "y"],
        ] {
            assert!(parse(args.into_iter().map(OsString::from)).is_err());
        }
        for (flag, expected) in [
            ("--version", Command::Version),
            ("-V", Command::Version),
            ("--migration-chains", Command::MigrationChains),
            ("--manifest", Command::Manifest),
            ("--causes", Command::Causes),
            ("--help", Command::Help),
        ] {
            assert_eq!(parse([OsString::from(flag)]).unwrap(), expected);
        }
        assert_eq!(
            parse(["--subc", "x"].map(OsString::from)).unwrap(),
            Command::Run("x".into())
        );
        // The daemon appends `--subc` itself; a module entry that lists it too is named.
        let duplicate = parse(["--subc", "x", "--subc", "x"].map(OsString::from))
            .unwrap_err()
            .to_string();
        assert!(
            duplicate.contains("--subc given more than once"),
            "{duplicate}"
        );
        assert!(
            duplicate.contains("Try 'ck-thalamus-harness --help'"),
            "{duplicate}"
        );
        // The subcommand hands everything after it to its own closed parser.
        assert_eq!(
            parse(["restore-install", "copy.db", "--bad"].map(OsString::from)).unwrap(),
            Command::RestoreInstall(vec!["copy.db".into(), "--bad".into()])
        );
        assert!(parse(["--version", "restore-install"].map(OsString::from)).is_err());
        assert_eq!(
            parse(["pi-head", "list", "--data", "/d"].map(OsString::from)).unwrap(),
            Command::PiHead(vec!["list".into(), "--data".into(), "/d".into()])
        );
        assert_eq!(
            parse(["launch-digests", "--data", "/d"].map(OsString::from)).unwrap(),
            Command::LaunchDigests(vec!["--data".into(), "/d".into()])
        );
        assert!(parse(["--version", "pi-head"].map(OsString::from)).is_err());
        assert_eq!(
            parse(["move-sessions", "--dry-run"].map(OsString::from)).unwrap(),
            Command::MoveSessions(vec!["--dry-run".into()])
        );
        assert_eq!(
            parse(["restore-agents", "--dry-run"].map(OsString::from)).unwrap(),
            Command::RestoreAgents(vec!["--dry-run".into()])
        );
        assert_eq!(
            parse(["reclaim-lines", "--data", "/d", "--bad"].map(OsString::from)).unwrap(),
            Command::ReclaimLines(vec!["--data".into(), "/d".into(), "--bad".into()])
        );
        assert!(parse(["--version", "reclaim-lines"].map(OsString::from)).is_err());
        // There is one module mode: `--pi-heads`, which once started the module as
        // thalamus-pi, is refused as an unknown flag.
        assert!(parse(["--pi-heads", "--subc", "x"].map(OsString::from)).is_err());
    }
    #[test]
    fn the_second_name_makes_the_arguments_those_of_harness() {
        let given = |argv: &[&str]| -> Vec<String> {
            arguments(argv.iter().map(OsString::from))
                .into_iter()
                .map(|arg| arg.into_string().unwrap())
                .collect()
        };
        for program in [
            "ck-harness",
            "ck-harness.exe",
            "/usr/local/bin/ck-harness",
            "bin/ck-harness.exe",
        ] {
            assert_eq!(
                given(&[program, "install", "claude-code"]),
                ["harness", "install", "claude-code"],
                "{program}"
            );
            assert_eq!(given(&[program]), ["harness"]);
        }
        for program in [
            "ck-thalamus-harness",
            "/opt/ck-harness/ck-thalamus-harness",
            "ck-harness-old",
            "ck-thalamus-harness.exe",
            "",
        ] {
            assert_eq!(
                given(&[program, "--subc", "x"]),
                ["--subc", "x"],
                "{program}"
            );
        }
        assert_eq!(
            parse(["harness", "status"].map(OsString::from)).unwrap(),
            Command::Harness(vec!["status".into()])
        );
    }
    #[test]
    fn provenance_and_migration_probes_are_honest() {
        let sha = "0123456789012345678901234567890123456789";
        assert_eq!(
            version_line("1", sha, "clean"),
            format!("ck-thalamus-harness 1 (commit {sha})")
        );
        assert_eq!(
            version_line("1", sha, "dirty"),
            "ck-thalamus-harness 1 (dirty)"
        );
        for state in ["unknown", "no_git_dir", "future"] {
            assert_eq!(
                version_line("1", sha, state),
                "ck-thalamus-harness 1 (commit unknown)"
            );
        }
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&migration_chains()).unwrap(),
            serde_json::Value::Object(
                [
                    ("thalamus", 1_u32),
                    ("thalamus_high_water", 1_u32),
                    ("thalamus_ledger", 1_u32),
                    ("thalamus_routing_admissions", 1_u32),
                    ("thalamus_agent_data", 1_u32),
                    ("thalamus_stream_discard", 1_u32),
                    ("thalamus-personal-tasks", 1_u32),
                    ("thalamus-personal-notices", 1_u32),
                    ("thalamus_media_boundary", 1_u32),
                    ("thalamus_legacy_discard", 1_u32),
                    ("thalamus_tool_call_prune", 1_u32),
                    ("thalamus_retirement_erase", 1_u32),
                    ("thalamus_delivery_session_index", 1_u32),
                    ("thalamus_budget_release", 1_u32),
                    ("thalamus_held_steps", 1_u32),
                    ("thalamus_payer_pending_run", 1_u32),
                    ("thalamus_block_order", 1_u32),
                    ("thalamus_stopped_steps", 1_u32),
                    ("thalamus_submit_call_index", 1_u32),
                    ("thalamus_tool_result", 1_u32),
                    ("thalamus_late_dispatch_epoch", 1_u32),
                    ("thalamus_card_withdrawal", 1_u32),
                    ("thalamus_head_backup", 1_u32),
                    ("thalamus_own_signs", 1_u32),
                    ("thalamus_call_recovery", 1_u32),
                    ("thalamus_idle_checks", 1_u32),
                    ("thalamus_closed_parts", 1_u32),
                    ("thalamus_client_messages", 1_u32),
                    ("thalamus_pre_tool", 1_u32),
                    ("thalamus_post_tool", 1_u32),
                    ("thalamus_step_pictures", 1_u32),
                    ("thalamus_journal_position", 1_u32),
                    ("thalamus_bring_back", 1_u32),
                    ("thalamus_bring_back_chosen_folder", 1_u32),
                    ("thalamus_bring_back_held_files", 1_u32),
                    ("thalamus_open_turn_notes", 1_u32),
                    ("thalamus_ride_refs", 1_u32),
                    ("thalamus_routing_paid_credits", 1_u32),
                    ("thalamus_limits_word", 1_u32),
                    ("thalamus_budget_release_owner", 1_u32),
                    ("thalamus_import", 1_u32),
                    ("thalamus_import_prepare", 1_u32),
                    ("thalamus_import_deletion", 1_u32),
                    ("thalamus_restored_sessions", 1_u32),
                    ("thalamus_budget_release_run", 1_u32),
                ]
                .into_iter()
                .map(|(name, version)| (name.to_owned(), serde_json::Value::from(version)))
                .collect()
            )
        );
        assert_eq!(
            provenance(None).wire_crate_version.as_deref(),
            Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
        );
    }
}
