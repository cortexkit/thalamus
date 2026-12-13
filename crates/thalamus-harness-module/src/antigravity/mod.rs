//! Process-per-session Antigravity host, driven over ACP.

use std::path::PathBuf;

mod acp;
mod descriptor;
pub mod gateway;
pub(crate) mod history;
pub mod hook;
pub(crate) mod host;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod ports;
mod process;
mod route;
mod tools;

pub use crate::runner::host::ANTIGRAVITY as HARNESS;

pub const PINNED_VERSION: &str = "1.5.29";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub executable: PathBuf,
    pub version: String,
    pub gateway: bool,
}
