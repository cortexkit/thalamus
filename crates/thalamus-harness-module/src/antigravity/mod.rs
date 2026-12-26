//! Process-per-session Antigravity host, driven over ACP.

use std::path::PathBuf;

mod acp;
pub(crate) mod backup;
pub(crate) mod company;
mod descriptor;
mod fork;
pub mod gateway;
pub(crate) mod history;
pub mod hook;
pub(crate) mod host;
pub(crate) mod layouts;
pub(crate) use layouts::save_recorded as save_recorded_layouts;
pub(crate) mod ports;
mod process;
mod prompt_text;
mod resume;
mod route;
pub(crate) use route::served;
mod steps;
mod tools;

pub use crate::runner::host::ANTIGRAVITY as HARNESS;

pub const PINNED_VERSION: &str = "1.6.1";

pub(crate) fn supports_version(version: &str) -> bool {
    descriptor::pinned_linux_image(version).is_some()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub executable: PathBuf,
    pub version: String,
    pub gateway: bool,
}
