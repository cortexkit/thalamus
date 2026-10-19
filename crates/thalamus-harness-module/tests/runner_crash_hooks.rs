//! The runner's named crash points exist only in builds with the test-only
//! `runner-crash-hooks` feature. Their one entry is the `THALAMUS_RUNNER_CRASH_DIR`
//! variable, so the variable's name appearing in the module binary means hook code
//! was compiled in.

use cortexkit_test_support::ckdev_binary;

#[test]
fn the_module_binary_holds_crash_hook_code_only_with_its_feature() {
    // Read the staged copy rather than the build output, like every other test here,
    // so no test touches the target directory's binary directly.
    let binary_path = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let path = binary_path.display();
    let binary = std::fs::read(&binary_path).unwrap();
    let needle = b"THALAMUS_RUNNER_CRASH_DIR";
    let compiled_in = binary.windows(needle.len()).any(|w| w == needle);
    assert_eq!(
        compiled_in,
        cfg!(feature = "runner-crash-hooks"),
        "{path}: crash hook code compiled in = {compiled_in}"
    );
}
