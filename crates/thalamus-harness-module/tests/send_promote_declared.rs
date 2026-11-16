//! Integration tests link the shipping library, without its `cfg(test)` declarations.
use thalamus_harness_module::runner;

#[test]
fn shipping_hosts_declare_send_promote() {
    for (host, describe) in [
        ("OpenCode 2", runner::describe_opencode2()),
        ("Pi", runner::describe_pi()),
        ("Claude Code", runner::describe_claude_code()),
    ] {
        assert!(
            describe["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|group| group == "send_promote"),
            "{host}: {describe}"
        );
        assert!(
            describe["majors"][0]["ops"]
                .as_array()
                .unwrap()
                .iter()
                .any(|op| op == "session.promote"),
            "{host}: {describe}"
        );
    }
}
