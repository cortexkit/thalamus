//! Explicit source inventory, separate from its mapping so omissions are testable.
use super::Operation;

pub const SHARED_COMMANDS: &[&str] = &[
    "ctx-status",
    "ctx-recomp",
    "ctx-rescore",
    "ctx-wrapup",
    "ctx-flush",
    "ctx-dream",
    "ctx-embed",
];
pub const PI_COMMANDS: &[&str] = &["todos"];
pub const OPENCODE_RPCS: &[&str] = &[
    "sidebar-snapshot",
    "session-owner",
    "status-detail",
    "embed-detail",
    "compartment-count",
    "rescore",
    "recomp",
    "flush",
    "wrapup",
    "embed",
    "toast-duration",
    "get-announcement",
    "mark-announced",
    "debug.memoryUsage",
    "debug.heapSnapshot",
];
pub const UNREGISTERED_CLIENT_CALLS: &[&str] = &["dream"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mapping {
    Mc(&'static [Operation]),
    Local,
    Unsupported(&'static str),
}

pub fn command_mapping(name: &str, pi: bool) -> Option<Mapping> {
    use Operation::*;
    Some(match name {
        "ctx-status" => Mapping::Mc(&[ReadSidebar, ReadStatus]),
        "ctx-recomp" => Mapping::Mc(&[RecompPreview, RecompStart]),
        "ctx-rescore" => Mapping::Mc(&[Rescore]),
        "ctx-wrapup" => Mapping::Mc(&[Wrapup]),
        "ctx-flush" => Mapping::Mc(&[Flush]),
        "ctx-dream" => Mapping::Mc(&[Dream]),
        "ctx-embed" => Mapping::Mc(&[ReadEmbed, Embed]),
        "todos" if pi => Mapping::Mc(&[ReadTodos]),
        _ => return None,
    })
}

pub fn rpc_mapping(name: &str) -> Option<Mapping> {
    use Operation::*;
    Some(match name {
        "sidebar-snapshot" => Mapping::Mc(&[ReadSidebar]),
        "session-owner" => Mapping::Local,
        "status-detail" => Mapping::Mc(&[ReadStatus]),
        "embed-detail" => Mapping::Mc(&[ReadEmbed]),
        "compartment-count" => Mapping::Mc(&[ReadCompartmentCount]),
        "rescore" => Mapping::Mc(&[Rescore]),
        "recomp" => Mapping::Mc(&[RecompPreview, RecompStart]),
        "flush" => Mapping::Mc(&[Flush]),
        "wrapup" => Mapping::Mc(&[Wrapup]),
        "embed" => Mapping::Mc(&[ReadEmbed, Embed]),
        "toast-duration" | "get-announcement" | "mark-announced" => Mapping::Local,
        "debug.memoryUsage" => Mapping::Unsupported("privileged diagnostics are off by default"),
        "debug.heapSnapshot" => {
            Mapping::Unsupported("heap snapshots are unsupported through the bridge")
        }
        "dream" => Mapping::Unsupported("dream client RPC is not registered"),
        _ => return None,
    })
}
