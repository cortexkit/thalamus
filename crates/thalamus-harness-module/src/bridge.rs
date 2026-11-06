//! The window transport (`shim_v4`) through which the Pi extension and the OpenCode 2 and
//! Claude Code hosts hand a session's messages and model steps to the runner, and the view
//! edits and retired step-journal namespace of the earlier shim (`shim`).
pub mod shim;
pub mod shim_v4;
