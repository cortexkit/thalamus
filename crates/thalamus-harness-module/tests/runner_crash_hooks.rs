//! The runner's named crash points exist only in builds with the test-only
//! `runner-crash-hooks` feature. Their one entry is the `THALAMUS_RUNNER_CRASH_DIR`
//! variable, so the variable's name appearing in the module binary means hook code
//! was compiled in.

#[test]
fn the_module_binary_holds_crash_hook_code_only_with_its_feature() {
    let path = env!("CARGO_BIN_EXE_ck-thalamus-harness");
    let binary = std::fs::read(path).unwrap();
    let needle = b"THALAMUS_RUNNER_CRASH_DIR";
    let compiled_in = binary.windows(needle.len()).any(|w| w == needle);
    assert_eq!(
        compiled_in,
        cfg!(feature = "runner-crash-hooks"),
        "{path}: crash hook code compiled in = {compiled_in}"
    );
}
