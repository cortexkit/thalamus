//! `host` prepares hosted head and on-demand Pi launches. The harness module uses
//! a holder to run the process and own its RPC pipes. `session_file` reads a
//! journal's header, and `content` reads its entries without changing the file.

pub mod content;
#[cfg(any(unix, windows))]
pub mod host;
pub mod session_file;
