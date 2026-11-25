use super::*;
use crate::runner::host::Host;
use cortexkit_role_llm_runner::capabilities as groups;
use cortexkit_role_routing::{parse_consumer_declarations, ROLE_DECLARATIONS_KEY};
use serde_json::{json, Value};

#[test]
fn routing_capabilities_follow_role_describe_groups() {
    use HarnessCapability::*;

    assert!(routing_capabilities(&[], true).is_empty());
    for (group, expected) in [
        (groups::PLANS, &[Plans][..]),
        (groups::FORK_ANSWER, &[ForkAnswer][..]),
        (groups::STRUCTURED_OUTPUT, &[SubmitTool, FinalText][..]),
        (groups::MAX_OUTPUT_TOKENS, &[OutputCap][..]),
        (groups::NO_TOOLS, &[OneOff][..]),
        (groups::SUBMIT_STREAMED_SIBLINGS, &[][..]),
        (groups::TOOL_VERSIONS, &[][..]),
    ] {
        assert_eq!(routing_capabilities(&[group], true), expected, "{group}");
    }
    assert!(routing_capabilities(&[groups::NO_TOOLS], false).is_empty());
}

#[test]
fn routing_harness_starts_sessions_matches_each_host() {
    use crate::{claude_code, opencode2, pi_head};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let opencode2 = opencode2::Opencode2Host::new(
        ledger.clone(),
        opencode2::Config {
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: opencode2::Hosts::default(),
            fork_tools: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
        },
        root,
    );
    let claude = claude_code::host::ClaudeCodeHost::new(
        ledger,
        claude_code::Config {
            executable: root.join("claude"),
            plugin: None,
            version: "2.1.326".into(),
            fork_tools: false,
        },
        root,
    );
    let manifest = serde_json::to_value(manifest(None)).unwrap();
    let limits = &manifest["role_declarations"][ROLE_DECLARATIONS_KEY]["runner"]["harness_limits"];
    for (harness, host) in [
        (opencode2::HARNESS, &opencode2 as &dyn Host),
        (claude_code::HARNESS, claude.as_ref()),
    ] {
        assert_eq!(
            limits[harness]["starts_sessions"].as_bool(),
            Some(host.starts_sessions()),
            "{harness}"
        );
    }
    assert_eq!(
        limits[pi_head::HARNESS]["starts_sessions"].as_bool(),
        Some(pi_head::PiHeadHost::STARTS_SESSIONS)
    );
}

#[test]
fn routing_harness_limits_pin_opencode2_only() {
    let manifest = serde_json::to_value(manifest_with_harnesses(None, &["opencode2"])).unwrap();
    let slot = &manifest["role_declarations"][ROLE_DECLARATIONS_KEY];
    let runner = parse_consumer_declarations(slot).unwrap().runner.unwrap();
    assert!(runner.starts_sessions);
    assert_eq!(runner.harnesses.unwrap(), ["opencode2"]);
    assert_eq!(runner.default_harness.as_deref(), Some("opencode2"));
    assert_eq!(
        runner.harness_limits.unwrap(),
        json!({"opencode2": {
            "starts_sessions": true,
            "capabilities": ["plans", "fork_answer", "submit_tool", "final_text", "output_cap", "one_off"],
            "pairs": [
                {"wire_api": "anthropic.messages", "auth_method": "oauth"},
                {"wire_api": "openai.chatgpt_responses", "auth_method": "chatgpt"},
                {"wire_api": "openai.chat_completions", "auth_method": "apikey"},
                {"wire_api": "google.code_assist", "auth_method": "antigravity"},
            ],
            "explicit_providers": [
                "anthropic", "openai", "google", "deepseek", "cerebras", "openrouter", "opencode", "opencode-go", "ollama-cloud",
            ],
            "exclude": super::opencode_zen::OPENCODE_ZEN_EXCLUDE,
        }})
    );
    // The Zen exclude keeps the free Chat Completions models and drops the paid ones and
    // the free ones OpenCode drives with another wire API, which go out without a key.
    let exclude = super::opencode_zen::OPENCODE_ZEN_EXCLUDE;
    assert!(exclude.contains(&"opencode/gpt-6.2-sol"));
    assert!(exclude.contains(&"opencode/minimax-m3-free"));
    assert!(!exclude.contains(&"opencode/deepseek-v4.1-flash-free"));
    assert!(exclude.iter().all(|route| route.starts_with("opencode/")));
}

#[tokio::test]
async fn routing_hello_runner_entry_bytes() {
    for (name, harnesses) in [
        ("all-harnesses.json", None),
        ("opencode2-only.json", Some(&["opencode2"][..])),
    ] {
        let (mut module, mut daemon) = tokio::io::duplex(16_384);
        let (result, hello) = tokio::join!(
            async {
                match harnesses {
                    None => handshake(&mut module, None).await,
                    Some(harnesses) => {
                        handshake_manifest(
                            &mut module,
                            None,
                            manifest_with_harnesses(None, harnesses),
                        )
                        .await
                    }
                }
            },
            async {
                let hello = read_frame(&mut daemon).await.unwrap().unwrap();
                drop(daemon);
                hello
            }
        );
        assert_eq!(
            result.unwrap_err().to_string(),
            "daemon closed before HELLO_ACK"
        );
        assert_eq!(hello.header.ty, FrameType::Hello);

        let body = std::str::from_utf8(&hello.body).unwrap();
        let (_, tail) = body.split_once(r#""routing/v1":{"runner":"#).unwrap();
        let mut stream = serde_json::Deserializer::from_str(tail).into_iter::<Value>();
        let runner = stream.next().unwrap().unwrap();
        assert_eq!(
            runner["harnesses"],
            json!(harnesses.unwrap_or(&["opencode2", "pi", "claude-code"]))
        );
        // Keep the bytes from the frame rather than reserializing the parsed object.
        let raw = &tail[..stream.byte_offset()];
        // Record before comparing, so a deliberate change can be recorded and then checked.
        if let Some(output) = std::env::var_os("THALAMUS_RECORD_ROUTING_RUNNER") {
            std::fs::write(PathBuf::from(output).join(name), raw).unwrap();
        }
        #[cfg(unix)]
        if harnesses.is_none() {
            let shipping =
                include_str!("../../test-vectors/routing-opencode-zen-v1/all-harnesses.json");
            if cfg!(feature = "test-support") {
                let mut expected: Value = serde_json::from_str(shipping).unwrap();
                expected["harness_limits"]["pi"]["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("one_off"));
                assert_eq!(runner, expected);
            } else {
                assert_eq!(raw, shipping);
            }
        }
    }
}
