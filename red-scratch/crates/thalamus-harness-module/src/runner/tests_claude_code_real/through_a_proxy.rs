//! A chat on a computer that reaches the internet only through a proxy.
use super::*;
use crate::upstream_tls::proxy_tests::{alone, files_naming, Answers, Proxy, SIGN_IN};

#[test]
#[ignore = "needs Claude Code 2.1.357 or newer in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
fn real_claude_code_a_chat_goes_through_the_computers_proxy() {
    let name = "runner::tests_claude_code_real::through_a_proxy::\
                real_claude_code_a_chat_goes_through_the_computers_proxy";
    alone(name, async {
        let rig = Rig::start("real-claude-code-proxy").await;
        let model = crate::claude_code::gateway::tests::provider().await;
        model.replies.lock().unwrap().extend([
            text_reply("Through the proxy."),
            text_reply("Through the proxy."),
        ]);
        let proxy = Proxy::of_this_process(
            Answers::To(SIGN_IN),
            &rig.root,
            &["api.anthropic.com"],
            model.authority.parse().unwrap(),
        );
        let upstream = crate::claude_code::gateway::Upstream::anthropic();
        let (_routing, _gateway) = rig.route_gateway_upstream(upstream).await;
        let binding = rig.binding("cc-proxy");
        let send = json!({"prompt": "Say hello.", "send_id": "proxy", "model": super::model(),
            "plan": plan()});
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
        assert!(!model.received.lock().unwrap().is_empty());
        let asked = proxy.asked();
        assert!(!asked.is_empty());
        for server in asked {
            assert_eq!(server, "api.anthropic.com:443");
        }
        assert_eq!(files_naming(&rig.root, "pass-word"), Vec::<PathBuf>::new());
        rig.host.shutdown().await;
    });
}
