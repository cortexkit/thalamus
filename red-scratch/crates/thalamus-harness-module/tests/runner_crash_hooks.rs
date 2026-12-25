//! The runner's named crash points and its model-input capture are compiled only with
//! the test-only `runner-crash-hooks` feature. The crash points read the
//! `THALAMUS_RUNNER_CRASH_DIR` environment variable and the capture writes the file
//! `runner-model-inputs.jsonl`; either string appearing in the module binary means the
//! code using it was compiled in.

use cortexkit_test_support::ckdev_binary;

#[test]
fn the_module_binary_holds_crash_hook_code_only_with_its_feature() {
    // Read the staged copy rather than the build output, like every other test here,
    // so no test touches the target directory's binary directly.
    let binary_path = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let path = binary_path.display();
    let binary = std::fs::read(&binary_path).unwrap();
    // The crash dir variable is the hooks' entry; the model-input record file is the
    // model capture's, which lives behind the same feature.
    for needle in [
        b"THALAMUS_RUNNER_CRASH_DIR".as_slice(),
        b"runner-model-inputs.jsonl".as_slice(),
    ] {
        let compiled_in = binary.windows(needle.len()).any(|w| w == needle);
        assert_eq!(
            compiled_in,
            cfg!(feature = "runner-crash-hooks"),
            "{path}: {} compiled in = {compiled_in}",
            String::from_utf8_lossy(needle)
        );
    }
}

#[test]
fn the_control_close_trigger_is_absent_without_debug_crash_hooks() {
    let binary_path = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let binary = std::fs::read(binary_path).unwrap();
    let needle = b"runner-close-control.trigger";
    let present = binary.windows(needle.len()).any(|bytes| bytes == needle);
    assert_eq!(
        present,
        cfg!(all(feature = "runner-crash-hooks", debug_assertions, unix))
    );
}
