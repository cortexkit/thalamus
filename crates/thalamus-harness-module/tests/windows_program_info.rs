#![cfg(windows)]
//! A program without its name builds and runs as before, so nobody would notice when the call
//! in `build.rs` gets lost.

use cortexkit_windows_program_info::{check_program, module_name, Program};

#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    check_program(
        env!("CARGO_BIN_EXE_ck-thalamus-harness").as_ref(),
        &Program {
            file: "ck-thalamus-harness",
            description: module_name("thalamus-harness"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
