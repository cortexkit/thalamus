//! A chat on a computer that reaches the internet only through a proxy.
use super::*;
use crate::upstream_tls::proxy_tests::{alone, files_naming, Answers, Proxy, SIGN_IN};

#[test]
#[ignore = "needs a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
fn real_antigravity_a_chat_goes_through_the_computers_proxy() {
    let name = "antigravity::host::tests_real::through_a_proxy::\
                real_antigravity_a_chat_goes_through_the_computers_proxy";
    const GOOGLE: &str = "daily-cloudcode-pa.googleapis.com";
    alone(name, async {
        let rig = Rig::new();
        let proxy = Proxy::of_this_process(Answers::To(SIGN_IN), &rig.root, &[GOOGLE], rig.addr);
        let host = AntigravityHost::new(rig.ledger.clone(), rig.config.clone(), &rig.root);
        let upstream = crate::antigravity::ports::Upstream::GoogleStandIn;
        let module = rig.start_host_to(host, None, upstream).await;
        let binding = rig.binding();
        let run = module.start_run(&binding, "proxy", "Say hello.").await;
        let status = settle(&module.runner, &binding, &run, 90).await;
        assert_eq!(status["state"], "completed", "{status}");
        assert!(!rig.requests().is_empty());
        let asked = proxy.asked();
        assert!(!asked.is_empty());
        for server in asked {
            assert_eq!(server, format!("{GOOGLE}:443"));
        }
        assert_eq!(files_naming(&rig.root, "pass-word"), Vec::<PathBuf>::new());
        module.stop().await;
    });
}
